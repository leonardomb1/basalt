//! The build graph. The catalog's function docs are generated from docs/ at build
//! time (`tools/fn_docs.zig`). The e2e and docs tests see the engine only as the `basalt` module,
//! its public API; the docs check reads docs/, so it always re-runs. The unit tests run
//! from the repo root, since one of them reads src/. Coverage builds the
//! tests with LLVM, since kcov cannot read the self-hosted backend's debug info, and makes
//! zig-out/ first, since kcov creates only its own folder. It checks the two suites' exit
//! code, as commands left the terminal wait for each other: they run at once, and each
//! prints when it ends.

const std = @import("std");

/// The pages the catalog takes each function's one-sentence doc from, the first
/// that describes a function winning (`tools/fn_docs.zig`).
const doc_pages = [_][]const u8{
    "docs/reference/functions.md",
    "docs/reference/json.md",
    "docs/reference/records.md",
    "docs/reference/regex.md",
    "docs/language/aggregates.md",
    "docs/language/queries.md",
    "docs/language/windows.md",
    "docs/language/sources.md",
    "docs/reference/expressions.md",
};

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const strip_opt = b.option(bool, "strip", "Omit debug info from the binary (default: no for the CLI, yes for basalt.wasm)");
    const strip = strip_opt orelse false;

    const fn_docs_gen = b.addRunArtifact(b.addExecutable(.{
        .name = "fn-docs",
        .root_module = b.createModule(.{ .root_source_file = b.path("tools/fn_docs.zig"), .target = b.graph.host }),
    }));
    const fn_docs = fn_docs_gen.addOutputFileArg("fn_docs.zig");
    for (doc_pages) |page| fn_docs_gen.addFileArg(b.path(page));

    const opts = b.addOptions();
    opts.addOption([]const u8, "version", @import("build.zig.zon").version);
    const llvm = b.option(bool, "llvm", "Build the binary with the LLVM backend, whose debug info kcov reads") orelse false;
    const stats = b.option(bool, "stats", "Count key table probes and print them after a run") orelse false;
    opts.addOption(bool, "stats", stats);

    const root_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = strip,
    });
    root_module.addOptions("build_options", opts);
    root_module.addAnonymousImport("fn_docs", .{ .root_source_file = fn_docs });

    const exe_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = strip,
        .unwind_tables = if (optimize != .Debug and !stats) .none else null,
    });
    exe_module.addOptions("build_options", opts);
    exe_module.addAnonymousImport("fn_docs", .{ .root_source_file = fn_docs });

    const exe = b.addExecutable(.{
        .name = "basalt",
        .root_module = exe_module,
        .use_llvm = if (llvm) true else null,
    });
    b.installArtifact(exe);

    const wasm_module = b.createModule(.{
        .root_source_file = b.path("src/wasm.zig"),
        .target = b.resolveTargetQuery(.{ .cpu_arch = .wasm32, .os_tag = .wasi, .cpu_features_add = std.Target.wasm.featureSet(&.{ .bulk_memory, .simd128, .sign_ext, .nontrapping_fptoint }) }),
        .optimize = if (optimize == .Debug) .ReleaseSmall else optimize,
        .strip = strip_opt orelse true,
        .single_threaded = true,
    });
    wasm_module.addOptions("build_options", opts);
    wasm_module.addAnonymousImport("fn_docs", .{ .root_source_file = fn_docs });
    const wasm = b.addExecutable(.{ .name = "basalt", .root_module = wasm_module });
    wasm.entry = .disabled;
    wasm.rdynamic = true;
    const wasm_step = b.step("wasm", "Build basalt.wasm, the engine over in-memory files, and its JavaScript glue");
    wasm_step.dependOn(&b.addInstallArtifact(wasm, .{}).step);
    wasm_step.dependOn(&b.addInstallFile(b.path("wasm/basalt.mjs"), "wasm/basalt.mjs").step);

    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    if (b.args) |args| run_cmd.addArgs(args);
    const run_step = b.step("run", "Run the basalt CLI");
    run_step.dependOn(&run_cmd.step);

    const filters = b.option([]const []const u8, "test-filter", "Run only the tests whose names contain this text (repeatable)") orelse &.{};

    const unit_tests = b.addTest(.{
        .root_module = root_module,
        .filters = filters,
    });
    const run_unit_tests = b.addRunArtifact(unit_tests);
    run_unit_tests.setCwd(b.path("."));

    const fuzz_iters = b.option(u32, "fuzz-iters", "Mutations per harness for `zig build fuzz` (default 200000)") orelse 200_000;
    const fuzz_seconds = b.option(u32, "fuzz-seconds", "Most seconds per harness for `zig build fuzz` (default 60)") orelse 60;
    const fuzz_tests = b.addRunArtifact(b.addTest(.{
        .name = "fuzz",
        .root_module = root_module,
        .filters = if (filters.len > 0) filters else &.{ "fuzz:", "a mutated certificate" },
    }));
    fuzz_tests.setCwd(b.path("."));
    fuzz_tests.setEnvironmentVariable("FUZZ_ITERS", b.fmt("{d}", .{fuzz_iters}));
    fuzz_tests.setEnvironmentVariable("FUZZ_SECONDS", b.fmt("{d}", .{fuzz_seconds}));
    fuzz_tests.has_side_effects = true;
    b.step("fuzz", "Pound every fuzz harness with -Dfuzz-iters mutations or for -Dfuzz-seconds, whichever ends first (use -Doptimize=ReleaseSafe)").dependOn(&fuzz_tests.step);

    const basalt_module = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    basalt_module.addOptions("build_options", opts);
    basalt_module.addAnonymousImport("fn_docs", .{ .root_source_file = fn_docs });
    const e2e_tests = b.addTest(.{
        .filters = filters,
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/e2e/run_test.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "basalt", .module = basalt_module }},
        }),
    });
    const run_e2e_tests = b.addRunArtifact(e2e_tests);

    const docs_tests = b.addTest(.{
        .filters = filters,
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/docs/examples_test.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "basalt", .module = basalt_module }},
        }),
    });
    const run_docs_tests = b.addRunArtifact(docs_tests);
    run_docs_tests.has_side_effects = true;
    run_docs_tests.setCwd(b.path("."));

    const test_step = b.step("test", "Run unit, end-to-end and documentation tests");
    test_step.dependOn(&run_unit_tests.step);
    test_step.dependOn(&run_e2e_tests.step);
    test_step.dependOn(&run_docs_tests.step);
    const docs_step = b.step("test-docs", "Check the SQL examples in docs/");
    docs_step.dependOn(&run_docs_tests.step);
    const unit_step = b.step("test-unit", "Run the unit tests in src/");
    unit_step.dependOn(&run_unit_tests.step);
    const tool_tests = b.addRunArtifact(b.addTest(.{
        .filters = filters,
        .root_module = b.createModule(.{ .root_source_file = b.path("tools/fn_docs.zig"), .target = b.graph.host }),
    }));
    test_step.dependOn(&tool_tests.step);
    unit_step.dependOn(&tool_tests.step);
    const e2e_step = b.step("test-e2e", "Run the end-to-end tests in tests/e2e/");
    e2e_step.dependOn(&run_e2e_tests.step);

    const coverage_step = b.step("coverage", "Measure the tests' line coverage of src/ (needs kcov)");
    if (b.findProgram(&.{"kcov"}, &.{})) |kcov| {
        const out_dir = b.getInstallPath(.prefix, "coverage");
        const include = b.fmt("--include-path={s}", .{b.pathFromRoot("src")});
        const mkdir = b.addSystemCommand(&.{ "mkdir", "-p", b.getInstallPath(.prefix, "") });
        mkdir.has_side_effects = true;
        const merge = b.addSystemCommand(&.{ kcov, "--merge", out_dir });
        const cov_unit = b.addTest(.{ .name = "cov-unit", .root_module = root_module, .use_llvm = true });
        const cov_e2e = b.addTest(.{ .name = "cov-e2e", .use_llvm = true, .root_module = b.createModule(.{
            .root_source_file = b.path("tests/e2e/run_test.zig"),
            .target = target,
            .optimize = .Debug,
            .imports = &.{.{ .name = "basalt", .module = basalt_module }},
        }) });
        for ([_]*std.Build.Step.Compile{ cov_unit, cov_e2e }, [_][]const u8{ "unit", "e2e" }) |t, name| {
            const dir = b.fmt("{s}-{s}", .{ out_dir, name });
            const run = b.addSystemCommand(&.{ kcov, include, dir });
            run.addArtifactArg(t);
            run.setCwd(b.path("."));
            run.has_side_effects = true;
            run.expectExitCode(0);
            run.step.dependOn(&mkdir.step);
            merge.addArg(dir);
            merge.step.dependOn(&run.step);
        }
        merge.has_side_effects = true;
        const summary = b.addRunArtifact(b.addExecutable(.{
            .name = "coverage-summary",
            .root_module = b.createModule(.{ .root_source_file = b.path("tools/coverage_summary.zig"), .target = b.graph.host }),
        }));
        summary.addArg(b.fmt("{s}/kcov-merged/coverage.json", .{out_dir}));
        summary.addArg(b.pathFromRoot("src"));
        summary.step.dependOn(&merge.step);
        summary.has_side_effects = true;
        coverage_step.dependOn(&summary.step);
    } else |_| {
        coverage_step.dependOn(&b.addFail("coverage needs kcov on the PATH (dnf install kcov, apt install kcov)").step);
    }

    const bench = b.addExecutable(.{
        .name = "bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/bench/simd.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{.{ .name = "simd", .module = b.createModule(.{
                .root_source_file = b.path("src/exec/simd.zig"),
                .target = target,
                .optimize = .ReleaseFast,
            }) }},
        }),
    });
    const run_bench = b.addRunArtifact(bench);
    const bench_step = b.step("bench", "Run SIMD microbenchmarks (ReleaseFast)");
    bench_step.dependOn(&run_bench.step);
}
