using Test
using PkgEvalFarm
using AWS
using Dates
using JSON
import PkgEval

const PEF = PkgEvalFarm

# PKGEVAL_TEST_ONLY=<name> runs a single expensive suite (seal, e2e, broker,
# moto, sim) for fast iteration; the cheap inline testsets always run.
const TEST_ONLY = get(ENV, "PKGEVAL_TEST_ONLY", "")
want(name) = isempty(TEST_ONLY) || TEST_ONLY == name

include("motohelpers.jl")

module DailyAnalysis
include(joinpath(@__DIR__, "..", "daily", "analyze.jl"))
end

@testset "PkgEvalFarm" begin

@testset "daily analysis" begin
    DA = DailyAnalysis
    day(i, statuses) = DA.Daily(Date(2026, 10, 1) + Day(i), "daily-$i", "sha$i", "1.14.0-DEV",
        Dict{String,Any}(pkg => Dict{String,Any}("status" => st, "version" => "1.0.0",
                                                 "duration" => 1.0)
                         for (pkg, st) in statuses), nothing)
    normal(i) = day(i, [["P$k" => "test" for k in 1:10]; "Bad" => "fail"; "Skipped" => "skip"])

    @testset "fluke days" begin
        # a day where almost nothing passed is a fluke; ordinary days are not, even
        # though the pass rate stays far below the 50% Nanosoldier's chart required
        dailies = [normal.(1:8); day(9, [["P$k" => "fail" for k in 1:10]; "Bad" => "fail"]); normal(10)]
        @test DA.fluke_days(dailies) == [falses(8); true; false]
        low = [day(i, [["P$k" => "test" for k in 1:4]; ["F$k" => "fail" for k in 1:6]]) for i in 1:5]
        @test !any(DA.fluke_days(low))
        entries = DA.index_entries(dailies)
        @test [e["outlier"] for e in entries] == [falses(8); true; false]
        # the newest day is always drawn
        @test !DA.index_entries(dailies[1:9])[end]["outlier"]

        # a lasting drop is flagged at first, then becomes the new normal
        drop(i) = day(i, [["P$k" => "test" for k in 1:7]; ["P$k" => "fail" for k in 8:10]])
        flags = DA.fluke_days([normal.(1:7); drop.(8:14)])
        @test flags[8]
        @test !any(flags[12:14])
    end

    @testset "unreliable packages" begin
        dailies = [normal.(1:8); day(9, [["P$k" => "fail" for k in 1:10]; "Bad" => "fail"]); normal(10)]
        # P1..P10 failed only on the fluke day, Skipped was never evaluated
        @test DA.unreliable_packages(dailies; today=Date(2026, 10, 11)) == ["Bad"]
        # outside the window nothing counts
        @test isempty(DA.unreliable_packages(dailies; today=Date(2026, 12, 1)))
    end

    @testset "signature log links" begin
        logs = "https://b/runs/d/logs/primary/"
        tests = Dict{String,Any}("A" => Dict{String,Any}(), "B" => Dict{String,Any}("log" => "B.2.log"),
                                 "C" => Dict{String,Any}("log" => nothing),
                                 "D" => Dict{String,Any}("log" => "https://b/runs/x/logs/primary/D.log"))
        sigs = Dict{String,Any}("clusters" => [Dict{String,Any}("n" => 4, "packages" => ["A", "B", "C", "D"])])
        pkgs = only(DA.with_logs(sigs, logs, tests)["clusters"])["packages"]
        @test [p["log"] for p in pkgs] == [logs * "A.log", logs * "B.2.log", nothing,
                                          "https://b/runs/x/logs/primary/D.log"]
        @test DA.log_url(nothing, "A", Dict()) === nothing
    end
end

@testset "schema" begin
    @testset "run ids" begin
        id = PEF.new_run_id(DateTime(2026, 7, 25, 1, 2, 3))
        @test startswith(id, "20260725-010203-")
        @test PEF.new_run_id() != PEF.new_run_id()
    end

    @testset "job keys" begin
        @test PEF.job_key("primary", "Example") == "primary#Example"
        @test PEF.split_job_key("primary#Example") == ("primary", "Example")
        # package names can't contain '#', but be safe about config names
        @test PEF.split_job_key("primary#Weird#Name") == ("primary", "Weird#Name")
    end

    @testset "DynamoDB marshalling" begin
        item = Dict("s" => "x", "n" => 3, "f" => 1.5, "b" => true, "nul" => nothing,
                    "l" => Any["a", 1], "m" => Dict("k" => "v"))
        @test PEF.ddb_parse(PEF.ddb_item(item)) == item
        @test PEF.ddb_wrap(3)["N"] == "3"
        @test PEF.ddb_unwrap(Dict("N" => "2.5")) === 2.5
    end

    @testset "Configuration round-trip" begin
        cfg = PkgEval.Configuration(; name="primary", julia="JuliaLang/julia#0123abc",
                                    buildflags=["LLVM_ASSERTIONS=1"], time_limit=120.0,
                                    rr=PkgEval.RREnabled, goal=:load)
        d = JSON.parse(JSON.json(PEF.config_to_dict(cfg)))  # through JSON, like DynamoDB
        cfg2 = PEF.config_from_dict(d)
        @test cfg2.name == "primary"
        @test cfg2.julia == "JuliaLang/julia#0123abc"
        @test cfg2.buildflags == ["LLVM_ASSERTIONS=1"]
        @test cfg2.time_limit == 120.0
        @test cfg2.rr == PkgEval.RREnabled
        @test cfg2.goal === :load
        # defaults are not serialized, so they keep tracking PkgEval
        @test !haskey(d, "memory_limit")
        @test !PkgEval.ismodified(cfg2, :memory_limit)
        # unknown settings fail loudly instead of being dropped
        @test_throws ErrorException PEF.config_from_dict(Dict("name" => "x", "frobnicate" => 1))
    end

    @testset "error_line extraction" begin
        el = PEF.error_line
        # first non-generic ERROR: line wins, ANSI/\r stripped
        @test el("Testing...\n\e[91mERROR: MethodError: no method matching f()\e[0m\r\n") ==
              "ERROR: MethodError: no method matching f()"
        # crash-class markers trump an earlier ERROR: line
        @test el("ERROR: whatever\njulia: gc.c:123: Assertion `x' failed\n") ==
              "julia: gc.c:123: Assertion `x' failed"
        @test el("Internal error: during type inference\n") ==
              "Internal error: during type inference"
        # among crash-class markers, the first *line* wins, not the first pattern
        @test el("Internal error: inference\njulia: Assertion `x' failed\n") ==
              "Internal error: inference"
        # generic restatements are skipped in favour of the failure location
        @test el("""
                 Loss: Test Failed at /pkg/test/runtests.jl:87
                 ERROR: LoadError: Some tests did not pass: 3 passed, 1 failed
                 """) == "Loss: Test Failed at /pkg/test/runtests.jl:87"
        @test el("all fine\nTesting X tests passed\n") === nothing
        # long lines are clipped to the 240-char budget
        long = "ERROR: " * "x"^300
        @test length(something(el(long))) == 240
        @test endswith(something(el(long)), "…")

        # candidate lists: log order within a tier, deduplicated by normalized
        # form (the /b variant collapses into the /a one), capped by `limit`
        elc = PEF.error_line_candidates
        @test elc("ERROR: Shared noise\n" *
                  "ERROR: MethodError: no method matching f() at /a/x.jl:1\n" *
                  "ERROR: MethodError: no method matching f() at /b/y.jl:2\n"; limit=4) ==
              ["ERROR: Shared noise",
               "ERROR: MethodError: no method matching f() at /a/x.jl:1"]
        # crash-class markers outrank ERROR: lines in the list, as for error_line
        @test elc("ERROR: x\nInternal error: boom\n"; limit=4) ==
              ["Internal error: boom", "ERROR: x"]
        @test length(elc(join(["ERROR: e$i" for i in 1:10], '\n'); limit=4)) == 4
        # error_line stays the first candidate
        @test el("ERROR: a\nERROR: b\n") == "ERROR: a"
        # a test that threw is known by its exception's message, past the
        # tested expression; other test errors keep their location line
        @test el("""
                 printf: Error During Test at /pkg/test/runtests.jl:11
                   Test threw exception
                   Expression: f(x) == 1
                   UndefVarError: `artifact_dir` not defined in `Clang_jll`
                   Stacktrace:
                 ERROR: LoadError: Some tests did not pass: 0 passed, 0 failed, 1 errored
                 """) == "UndefVarError: `artifact_dir` not defined in `Clang_jll`"
        @test el("x: Error During Test at /pkg/test/a.jl:2\n  Got exception outside of a @test\n" *
                 "  no clipboard command found\n  Stacktrace:\n") == "no clipboard command found"
        @test el("x: Error During Test at /pkg/test/a.jl:2\n Unexpected Pass\n Expression: f()\n") ==
              "x: Error During Test at /pkg/test/a.jl:2"
        # an exception outranks a plain failure, and the generic rethrow is skipped
        @test elc("a: Test Failed at /p/t.jl:1\nb: Error During Test at /p/t.jl:2\n" *
                  "  Test threw exception\n  KeyError: key 1 not found\n" *
                  "ERROR: LoadError: There was an error during testing\n"; limit=4) ==
              ["KeyError: key 1 not found", "a: Test Failed at /p/t.jl:1"]

        # pass-side noise hashes: one per distinct error-shaped line, empty for
        # a clean log (=> the attribute is omitted entirely)
        nh = PEF.pass_sig_hashes("ok\nERROR: expected error at /x/y.jl:3\nfine\n")
        @test nh == [PEF.FarmBot.sig_hash(
                        PEF.FarmBot.normalize_error_line("ERROR: expected error at /x/y.jl:3"))]
        @test isempty(PEF.pass_sig_hashes("all good\n"))
    end

    @testset "baseline re-runs over the cap" begin
        ref(p) = PEF.JobRef("r", "against", p)
        cands = [[("kill", ref("K$i")) for i in 1:60]; [("fail", ref("F")), ("crash", ref("C"))]]
        recheck, skipped = PEF.pick_rechecks(cands)
        @test length(recheck) == PEF.MAX_BASELINE_RECHECKS
        @test skipped == length(cands) - PEF.MAX_BASELINE_RECHECKS
        @test [j.package for j in recheck[1:2]] == ["C", "F"]   # kills go last
        @test PEF.pick_rechecks([("kill", ref("A"))]) == ([ref("A")], 0)
        # re-runs started while the run was going use up part of the limit
        recheck, skipped = PEF.pick_rechecks(cands; limit=1)
        @test [j.package for j in recheck] == ["C"] && skipped == length(cands) - 1
        @test PEF.pick_rechecks(cands; limit=-3) == (PEF.JobRef[], length(cands))
    end

    @testset "which baselines are due a re-run" begin
        due = PEF.recheck_due
        failed = Dict{String,Any}("status" => "fail", "cpu" => "znver4")
        @test due(failed, Dict{String,Any}("status" => "test", "reused_from" => "r0"))
        @test due(failed, Dict{String,Any}("status" => "test", "cpu" => "znver1"))
        @test !due(failed, Dict{String,Any}("status" => "test", "cpu" => "znver4"))
        @test !due(failed, Dict{String,Any}("status" => "fail", "reused_from" => "r0"))
        # a baseline is re-run once at most
        @test !due(failed, Dict{String,Any}("status" => "test", "cpu" => "znver1",
                                            "recheck_of" => "r"))
        @test !due(Dict{String,Any}("status" => "skip"),
                   Dict{String,Any}("status" => "test", "reused_from" => "r0"))
        @test !due(Dict{String,Any}("status" => "running"),
                   Dict{String,Any}("status" => "test", "reused_from" => "r0"))
        # without primary's CPU type only a reused baseline is in doubt
        @test !due(Dict{String,Any}("status" => "fail"),
                   Dict{String,Any}("status" => "test", "cpu" => "znver1"))

        # only a time-limit kill on another CPU type gets the separate limit
        ck = PEF.cpu_kill
        killed = Dict{String,Any}("status" => "kill", "reason" => "time_limit", "cpu" => "znver1")
        @test ck(killed, Dict{String,Any}("status" => "test", "cpu" => "znver4"))
        @test !ck(killed, Dict{String,Any}("status" => "test", "cpu" => "znver1"))
        @test !ck(killed, Dict{String,Any}("status" => "test"))
        @test !ck(merge(killed, Dict("reason" => "log_limit")),
                  Dict{String,Any}("status" => "test", "cpu" => "znver4"))
        @test !ck(merge(killed, Dict("status" => "fail")),
                  Dict{String,Any}("status" => "test", "cpu" => "znver4"))
    end

    @testset "uninstallable skips are refined by cause" begin
        rsr = PEF.refine_skip_reason
        @test rsr("uninstallable", "ERROR: LoadError: Unsatisfiable requirements detected for package A [123]:") ==
              "unresolvable"
        @test rsr("uninstallable", "ERROR: LoadError: Error building `Xpress`: \n") == "build_failed"
        @test rsr("uninstallable", "something else") == "uninstallable"
        @test rsr("uninstallable", nothing) == "uninstallable"
        @test rsr("test_failures", "Unsatisfiable requirements detected") == "test_failures"
        @test rsr(nothing, nothing) === nothing
        @test PEF.reason_message("unresolvable") == "package dependencies could not be resolved"
        @test PEF.reason_message("build_failed") == "a package build step failed"
    end

    @testset "seal overcommit stays off CPUs running tests" begin
        load = PEF.CpuLoad(4)
        PEF.occupy!(load, [0, 1], :test)
        PEF.occupy!(load, [2], :seal)
        # spill goes to a CPU with no test, the one with least seal work first
        @test PEF.quiet_cpu!(load) == 3
        @test PEF.quiet_cpu!(load) in (2, 3)
        @test load.tests == [1, 1, 0, 0] && sum(load.seal) == 3
        # with a test on every CPU it still runs, on the least loaded one
        PEF.occupy!(load, [2, 3], :test)
        @test PEF.quiet_cpu!(load) in (0, 1)
        # expansions run no sandbox and count nowhere
        PEF.occupy!(load, [0], :expand)
        @test load.tests == [1, 1, 1, 1]
        # a donor for a known held sandbox runs on its CPU
        before = copy(load.seal)
        @test PEF.donor_cpu!(load, [2]) == 2
        @test load.seal == before .+ [0, 0, 1, 0]
        PEF.vacate!(load, [2], :seal)
        @test load.seal == before
        # an unknown sandbox's donor is placed like spill
        quiet = PEF.CpuLoad(2)
        PEF.occupy!(quiet, [0], :test)
        @test PEF.donor_cpu!(quiet, Int[]) == 1

        # a test swaps its CPU for a free one without seal work
        load = PEF.CpuLoad(4)
        PEF.occupy!(load, [0], :seal)
        PEF.occupy!(load, [1], :seal)
        free = Channel{Int}(4)
        foreach(c -> put!(free, c), [1, 3])
        @test PEF.prefer_quiet_cpus!(free, [0], load) == [3]
        @test sort!([take!(free) for _ in 1:2]) == [0, 1]
        # ties keep the CPU already taken; an empty pool changes nothing
        put!(free, 2)
        @test PEF.prefer_quiet_cpus!(free, [3], load) == [3]
        @test take!(free) == 2
        @test PEF.prefer_quiet_cpus!(free, [0], load) == [0]
        # a wide test takes the quietest set
        foreach(c -> put!(free, c), [2, 3])
        @test sort!(PEF.prefer_quiet_cpus!(free, [0, 1], load)) == [2, 3]
        @test sort!([take!(free) for _ in 1:2]) == [0, 1]
    end

    @testset "held fetch time is accounted per evaluation" begin
        # overlapping holds of one evaluation count once
        PEF.register_held!("job1")
        t = Threads.Event()
        a = @async PEF.with_held(() -> (wait(t); :a), "job1")
        sleep(0.2)
        b = @async PEF.with_held(() -> (sleep(0.5); :b), "job1")
        @test fetch(b) === :b
        @test PEF.held_seconds("job1") >= 0.6   # still holding: counts the open hold
        notify(t)
        @test fetch(a) === :a
        total = PEF.held_seconds("job1")
        @test 0.6 <= total < 1.0   # counted once: summing would give about 1.2
        sleep(0.2)
        @test PEF.held_seconds("job1") == total   # nothing held now
        # names the worker did not register are not counted
        @test PEF.with_held(() -> 1, "other") == 1
        @test PEF.held_seconds("other") == 0.0
        @test PEF.with_held(() -> 1, "") == 1
        # a hold still running when its evaluation is forgotten ends quietly
        PEF.register_held!("job2")
        h = @async PEF.with_held(() -> (sleep(0.3); :h), "job2")
        sleep(0.1)
        PEF.forget_held!("job2")
        @test fetch(h) === :h
        @test PEF.held_seconds("job2") == 0.0
        PEF.forget_held!("job1")
        @test PEF.held_seconds("job1") == 0.0
        # an evaluation's CPUs are known while it is registered
        PEF.register_held!("job3"; cpus=[2, 5])
        @test PEF.held_cpus("job3") == [2, 5]
        @test PEF.held_cpus("other") == Int[]
        PEF.forget_held!("job3")
        @test PEF.held_cpus("job3") == Int[]
        # the client's deadline bounds the hold
        req(h...) = PEF.HTTP.Request("POST", "/ensure/v2/x", collect(h))
        @test PEF.client_hold_limit(req("X-PkgEval-Deadline" => "600.0")) == 600.0
        @test PEF.client_hold_limit(req()) == PEF.hold_limit()
        @test PEF.client_hold_limit(req("X-PkgEval-Deadline" => "junk")) == PEF.hold_limit()
    end

    @testset "sandbox loss is recognised in job logs" begin
        # lines from daily-2026-10-08, where shared sandbox files vanished mid-run
        for line in ("IOError: mkdir(\"/home\"; mode=0o777): no such file or directory (ENOENT)",
                     "IOError: mkdir(\"/home\"; mode=0o777): read-only file system (EROFS)",
                     "ERROR: SystemError: opening file \"/proc/self/stat\": No such file or directory",
                     "ERROR: SystemError: opening file \"/PkgEval.jl/scripts/precompile.jl\": No such file or directory",
                     "ERROR: LoadError: IOError: readdir(\"/opt/julia/share/julia/stdlib/v1.14\"): no such file or directory (ENOENT)",
                     "ERROR: LoadError: could not load library \"/opt/julia/bin/../lib/julia/libopenlibm.so.4\"",
                     "ERROR: LoadError: ArgumentError: \"/tmp\" is not a directory")
            @test PEF.sandbox_loss("Precompiling packages...\n" * line * "\nStacktrace:") !== nothing
        end
        @test PEF.sandbox_loss("ERROR: SystemError: opening file \"/home/pkgeval/data.csv\": No such file or directory") === nothing
        @test PEF.sandbox_loss("IOError: mkdir(\"/home/pkgeval/out\"; mode=0o777): no such file or directory (ENOENT)") === nothing
        @test PEF.sandbox_loss("ERROR: could not load library \"/opt/julia/bin/../lib/julia/libLLVM-17jl.so\"") === nothing
        @test PEF.sandbox_loss("IOError: readdir(\"/opt/julia/share/julia/test/data\"): no such file or directory (ENOENT)") === nothing
        @test PEF.sandbox_loss("") === nothing
        # lines from gh-6915896280, where hosts filled their disks
        for line in ("ERROR: LoadError: SystemError: close: No space left on device",
                     "ERROR: LoadError: objcache error (28): No space left on device",
                     "ERROR: LoadError: IOError: write: no space left on device (ENOSPC)",
                     "ERROR: LoadError: objcache error (-30793): MDB_SHORT_WRITE: Fewer bytes were written than requested")
            @test PEF.host_disk_full("Precompiling packages...\n" * line * "\nStacktrace:") !== nothing
        end
        @test PEF.host_disk_full("Test Failed at /home/pkgeval/test.jl:3") === nothing
    end

    @testset "the seal cache sweep spares recently fetched builds" begin
        mktempdir() do root
            withenv("PKGEVAL_SEAL_CACHE" => root) do
                file = joinpath(mkpath(joinpath(root, "build", "kv")), "key")
                write(file, "")
                PEF.sweep_seal_cache!(; max_age=3600)
                @test isfile(file)
                PEF.sweep_seal_cache!(; max_age=-1)
                @test !ispath(joinpath(root, "build"))
            end
        end
    end

    @testset "sig_hash" begin
        # FNV-1a 64: known vectors, since worker and bot must agree across
        # Julia versions (which Base.hash does not guarantee)
        sh = PEF.FarmBot.sig_hash
        @test sh("") == "cbf29ce484222325"     # offset basis
        @test sh("a") == "af63dc4c8601ec8c"
        @test length(sh("any other text")) == 16
    end
end

@testset "failure signature clustering" begin
    # unit-drive of the bot's report_json over fabricated DynamoDB items
    FB = PEF.FarmBot
    attr = FB.FarmLite.attr
    ctx = FB.FarmLite.LiteCtx(; region="us-east-1",
        creds=FB.FarmLite.AwsCreds("t", "t", nothing),
        queue_url="q", runs_table="r", jobs_table="j", bucket="b")
    run = FB.FarmLite.Item("run_id" => attr("RID"), "submitter" => attr("kc"),
                           "created_at" => attr("2026-07-30T06:00:00Z"),
                           "total_jobs" => attr(6))
    job(cfg, pkg, status; error_line=nothing, error_lines=nothing, pass_sigs=nothing) = begin
        it = FB.FarmLite.Item("config" => attr(cfg), "package" => attr(pkg),
                              "status" => attr(status), "duration" => attr(10.0))
        error_line === nothing || (it["error_line"] = attr(error_line))
        error_lines === nothing || (it["error_lines"] = attr(error_lines))
        pass_sigs === nothing || (it["pass_sigs"] = attr(pass_sigs))
        it
    end
    configs = [FB.ConfigInfo("primary", "JuliaLang/julia#abc", nothing),
               FB.ConfigInfo("against", "v1.12.0", nothing)]
    jobs = [
        # same failure modulo location/LoadError nesting: one cluster of two
        job("primary", "A", "fail";
            error_line="ERROR: LoadError: MethodError: no method matching f() at /a/x.jl:12"),
        job("against", "A", "test"),
        job("primary", "B", "fail";
            error_line="ERROR: MethodError: no method matching f() at /b/y.jl:99"),
        job("against", "B", "test"),
        # differs only in the address: still its own cluster, below the pair
        job("primary", "C", "crash"; error_line="Unreachable reached at 0xdeadbeef"),
        job("against", "C", "load"),
        # fails on both builds: not a new failure, excluded
        job("primary", "D", "fail"; error_line="ERROR: MethodError: no method matching f()"),
        job("against", "D", "fail"; error_line="ERROR: MethodError: no method matching f()"),
        # hard new failure without a recorded line: not in nfsig
        job("primary", "E", "fail"),
        job("against", "E", "test"),
        # the pass log shares the first candidate (its tests print that error
        # even when passing), so the signature comes from the second
        job("primary", "F", "fail";
            error_line="ERROR: Shared error between pass and fail",
            error_lines="ERROR: Shared error between pass and fail\n" *
                        "ERROR: Unique error on the failing side"),
        job("against", "F", "test";
            pass_sigs=FB.sig_hash(FB.normalize_error_line(
                "ERROR: Shared error between pass and fail"))),
        # every candidate shared with the pass: dropped from clustering
        job("primary", "G", "fail";
            error_line="ERROR: Shared error between pass and fail"),
        job("against", "G", "test";
            pass_sigs=FB.sig_hash(FB.normalize_error_line(
                "ERROR: Shared error between pass and fail"))),
    ]
    d = JSON.parse(FB.report_json(ctx, run, jobs, configs, 0.0, false))
    @test length(d["sigs"]) == 3
    @test d["sigs"][1]["n"] == 2  # most common first
    @test occursin("MethodError", d["sigs"][1]["label"])
    @test d["sigs"][2]["n"] == 1
    @test d["sigs"][3]["label"] == "ERROR: Unique error on the failing side"
    @test d["nfsig"] == Dict("A" => 0, "B" => 0, "C" => 1, "F" => 2)
    @test !haskey(d["nfsig"], "D") && !haskey(d["nfsig"], "E") && !haskey(d["nfsig"], "G")
    # no error lines recorded => the fields are omitted entirely
    d0 = JSON.parse(FB.report_json(ctx, run, [job("primary", "A", "fail"),
                                              job("against", "A", "test")],
                                   configs, 0.0, false))
    @test !haskey(d0, "sigs") && !haskey(d0, "nfsig")

    # one error in a dependency matches across the copies packages resolved,
    # but test failures in different packages' own files stay apart
    key = FB.signature_key
    @test key("ERROR: LoadError: syntax: bad around /home/pkgeval/.julia/packages/Interpolations/y3k1Z/src/a.jl:3") ==
          key("ERROR: syntax: bad around /home/pkgeval/.julia/packages/Interpolations/nM8Ab/src/a.jl:4")
    @test key("julia: /cache/build/builder-amdci5-8/julia/src/subtype.c:4085: Assertion `x' failed") ==
          key("julia: /cache/build/builder-amdci4-2/julia/src/subtype.c:4085: Assertion `x' failed")
    @test key("Test Failed at /home/pkgeval/.julia/packages/A/aaaaa/test/runtests.jl:3") !=
          key("Test Failed at /home/pkgeval/.julia/packages/B/bbbbb/test/runtests.jl:3")
    @test key("Piracy: Test Failed at /home/pkgeval/.julia/packages/Aqua/aaaaa/src/piracy.jl:206") ==
          key("Piracy: Test Failed at /home/pkgeval/.julia/packages/Aqua/bbbbb/src/piracy.jl:206")

    # the daily summary clusters every hard failure, naming the packages
    io = IOBuffer()
    FB.print_daily_signatures(io, 5,
        [("A", "ERROR: UndefVarError: `x` not defined"), ("B", "ERROR: other"),
         ("C", "ERROR: LoadError: UndefVarError: `x` not defined")])
    ds = JSON.parse("{" * String(take!(io))[2:end] * "}")["signatures"]
    @test ds["hard"] == 5 && ds["lines"] == 3
    @test only(ds["clusters"])["n"] == 2  # the single-package one is left out
    @test only(ds["clusters"])["key"] == "ERROR: UndefVarError: `x` not defined"
    @test only(ds["clusters"])["packages"] == ["A", "C"]

    # a retry's non-canonical log key is listed whole; canonical ones by dir
    logged(it, key) = (it["log_key"] = attr(key); it)
    dl = JSON.parse(FB.report_json(ctx, run,
        [logged(job("primary", "A", "test"), "runs/RID/logs/primary/A.2.log"),
         logged(job("against", "A", "test"), "runs/RID/logs/against/A.log")],
        configs, 0.0, false))
    row = only(dl["pkgs"])
    @test dl["logdirs"][row[10] + 1] == "runs/RID/logs/primary/A.2.log"
    @test dl["logdirs"][row[11] + 1] == "runs/RID/logs/against"

    # each side's CPU type indexes into `cpus`; -1 when not recorded
    oncpu(it, cpu) = (it["cpu"] = attr(cpu); it)
    dc = JSON.parse(FB.report_json(ctx, run,
        [oncpu(job("primary", "A", "test"), "znver1"), oncpu(job("against", "A", "test"), "znver4"),
         oncpu(job("primary", "B", "test"), "znver4"), job("against", "B", "test")],
        configs, 0.0, false))
    rows = Dict(r[1] => r for r in dc["pkgs"])
    @test dc["cpus"][rows["A"][12] + 1] == "znver1"
    @test dc["cpus"][rows["A"][13] + 1] == "znver4"
    @test dc["cpus"][rows["B"][12] + 1] == "znver4"
    @test rows["B"][13] == -1
    @test length(dc["cpus"]) == 2
end

@testset "fleet load history" begin
    FB = PEF.FarmBot
    # an excerpt of a real DescribeAutoScalingGroups response: the launch
    # template overrides carry weights too, and must not count as instances
    xml = """
    <DescribeAutoScalingGroupsResponse><DescribeAutoScalingGroupsResult><AutoScalingGroups><member>
      <MixedInstancesPolicy><LaunchTemplate><Overrides>
        <member><InstanceType>m5.8xlarge</InstanceType><WeightedCapacity>32</WeightedCapacity></member>
        <member><InstanceType>m5.12xlarge</InstanceType><WeightedCapacity>48</WeightedCapacity></member>
      </Overrides></LaunchTemplate></MixedInstancesPolicy>
      <MinSize>0</MinSize><MaxSize>384</MaxSize><DesiredCapacity>112</DesiredCapacity>
      <Instances>
        <member><InstanceId>i-1</InstanceId><LifecycleState>InService</LifecycleState><WeightedCapacity>32</WeightedCapacity></member>
        <member><InstanceId>i-2</InstanceId><LifecycleState>InService</LifecycleState><WeightedCapacity>48</WeightedCapacity></member>
        <member><InstanceId>i-3</InstanceId><LifecycleState>Pending</LifecycleState><WeightedCapacity>32</WeightedCapacity></member>
      </Instances>
    </member></AutoScalingGroups></DescribeAutoScalingGroupsResult></DescribeAutoScalingGroupsResponse>"""
    fleet = FB.parse_fleet_size(xml)
    @test (fleet.capacity, fleet.desired, fleet.max, fleet.instances) == (80, 112, 384, 2)
    empty = FB.parse_fleet_size("<MaxSize>384</MaxSize><DesiredCapacity>0</DesiredCapacity><Instances/>")
    @test (empty.capacity, empty.instances) == (0, 0)

    stats = """<GetMetricStatisticsResult><Datapoints>
      <member><Timestamp>2026-10-08T18:05:00Z</Timestamp><Average>96.4</Average><Unit>Percent</Unit></member>
      <member><Timestamp>2026-10-08T18:10:00Z</Timestamp><Average>91.6</Average><Unit>Percent</Unit></member>
      <member><Timestamp>2026-10-08T18:00:00Z</Timestamp><Average>12.0</Average><Unit>Percent</Unit></member>
    </Datapoints><Label>CPUUtilization</Label></GetMetricStatisticsResult>"""
    @test FB.parse_latest_average(stats) == 92
    @test FB.parse_latest_average("<Datapoints/>") == -1

    h = FB.LoadHistory(["t", "capacity", "cpu"], [[100, 32, 50], [400, 64, 75]])
    back = FB.FarmLite.parse_json(FB.load_json(h), FB.LoadHistory)
    @test back.fields == h.fields && back.rows == h.rows
    # a column added later reads as missing in older rows; a dropped one goes
    @test FB.reindex_rows(h, ["t", "cpu", "seal_queued"]) == [[100, 50, -1], [400, 75, -1]]
end

@testset "bot command parsing" begin
    parse_command = PEF.FarmBot.parse_command
    @test parse_command("hello world") === nothing
    let c = parse_command("@pkgeval `runtests([\"Example\"])`")
        @test c.packages == ["Example"]
        @test c.vs === nothing && c.error === nothing
    end
    @testset "duration cutoff" begin
        # plenty of short work: cutoff lands just above the mass needed to
        # backfill behind the longest job
        ests = [fill(60.0, 1000); fill(600.0, 50); [3000.0, 2700.0]]
        cutoff = PkgEvalFarm.duration_cutoff(ests; slots=4, margin=2.0)
        @test cutoff == 60.0                     # the mass condition crosses within
                                                 # the short jobs, so only they are fast
        @test sum(e for e in ests if e <= cutoff) >= 2.0 * 3000.0 * 4
        @test count(>(cutoff), ests) == 52       # 600s jobs and both stragglers: slow

        # a run too small to backfill anything degrades to a single class
        @test PkgEvalFarm.duration_cutoff([300.0, 600.0]; slots=128) == Inf
        @test PkgEvalFarm.duration_cutoff(Float64[]) == Inf

        # uniform durations (e.g. a first run with no history): single class
        @test PkgEvalFarm.duration_cutoff(fill(2700.0, 500); slots=128) == Inf ||
              count(>(PkgEvalFarm.duration_cutoff(fill(2700.0, 500); slots=128)), fill(2700.0, 500)) == 0
    end

    let c = parse_command("@pkgeval runtests(fresh_baseline = true)")
        @test c.fresh_baseline && c.error === nothing && isempty(c.packages)
    end
    let c = parse_command("@pkgeval `runtests([\"Foo\"], fresh_baseline = true)`")
        @test c.fresh_baseline && c.packages == ["Foo"]
    end
    let c = parse_command("@pkgeval runtests()")
        @test c.packages == String[] && c.vs === nothing && c.error === nothing
    end
    let c = parse_command("@pkgeval runtests([\"Foo\", \"Bar\"])")
        @test c.packages == ["Foo", "Bar"] && c.vs === nothing
    end
    let c = parse_command("please @pkgeval runtests(ALL, vs = \":master\")")
        @test c.packages == String[] && c.vs == ":master"
    end
    let c = parse_command("@pkgeval runtests(vs=\"v1.12.0\")")
        @test c.vs == "v1.12.0"
    end
    @test parse_command("@pkgeval runtests(rm(\"/\"))").error !== nothing
    @test parse_command("@pkgeval runtests(") === nothing

    resolve_vs = PEF.FarmBot.resolve_vs
    @test resolve_vs(":master", "JuliaLang/julia") == "JuliaLang/julia#master"
    @test resolve_vs("@0123abc", "JuliaLang/julia") == "JuliaLang/julia#0123abc"
    # version specs anchor to the repo: the farm always builds with assertions,
    # so "official release" download specs would dead-end on the workers
    @test resolve_vs("v1.12.0", "JuliaLang/julia") == "JuliaLang/julia#v1.12.0"
    @test resolve_vs("#1.12.6", "JuliaLang/julia") == "JuliaLang/julia#1.12.6"
end

@testset "webhook signatures" begin
    valid = PEF.FarmLite.valid_signature
    secret, body = "s3cret", "{\"zen\":\"Design for failure.\"}"
    sig = "sha256=" * bytes2hex(PEF.FarmLite.hmac(Vector{UInt8}(secret), body))
    @test valid(secret, body, sig)
    @test !valid(secret, body * " ", sig)          # tampered body
    @test !valid("wrong", body, sig)               # wrong secret
    @test !valid(secret, body, nothing)            # missing header
    @test !valid(secret, body, "sha256=abcd")      # wrong length
    @test !valid("", body, sig)                    # webhook disabled

    @test String(PEF.FarmLite.base64decode_lite("eyJ4Ijoi8J+SqSJ9")) == "{\"x\":\"💩\"}"
end

@testset "IMDS proxy credentials" begin
    import HTTP as TestHTTP
    served = Ref(0)
    router = TestHTTP.Router()
    TestHTTP.register!(router, "GET", "/credentials", req -> begin
        auth = TestHTTP.header(req, "Authorization", "")
        auth == "Bearer sekrit" || return TestHTTP.Response(401)
        served[] += 1
        TestHTTP.Response(200, JSON.json(Dict(
            "AccessKeyId" => "ASIATEST$(served[])", "SecretAccessKey" => "s",
            "Token" => "tok", "Expiration" => "2099-01-01T00:00:00Z")))
    end)
    port = rand(40001:50000)
    server = TestHTTP.serve!(router, "127.0.0.1", port)
    try
        url = "http://127.0.0.1:$port/credentials"
        creds = PEF.proxy_credentials(url, "sekrit")
        @test creds.access_key_id == "ASIATEST1"
        @test creds.token == "tok"
        @test creds.expiry == DateTime(2099, 1, 1)
        # renew fetches fresh credentials
        @test creds.renew().access_key_id == "ASIATEST2"
        # without the bearer token (what sandboxed code could attempt): rejected
        @test_throws TestHTTP.StatusError PEF.proxy_credentials(url, "wrong")
    finally
        close(server)
    end
end

want("seal") && @testset "seal unit tests" begin
    include("seal.jl")
end

want("e2e") && @testset "cache-protocol e2e" begin
    include("protocol_e2e.jl")
end

# moto.jl reuses BrokerTests fixtures, so broker comes along with it
(want("broker") || want("moto")) && @testset "broker unit tests" begin
    include("broker.jl")
end

want("moto") && @testset "moto integration" begin
    include("moto.jl")
end

want("sim") && @testset "farm simulation" begin
    include("sim.jl")
end

end
