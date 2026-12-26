const std = @import("std");

pub fn build(b: *std.Build) void {
    // The server's fixture package imports the driver sources by path.
    if (b.pkg_hash.len != 0) return;
    const target = b.standardTargetOptions(.{});
    const chosen = b.option(std.builtin.Optimize, "optimize", "Optimization mode (default fast, debug for unit tests)");
    const optimize: std.builtin.Optimize = chosen orelse switch (b.graph.release_mode) {
        .off, .fast, .any => .fast,
        .safe => .safe,
        .small => .small,
    };
    const exe = b.addExecutable(.{
        .name = "zig-http-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    b.installArtifact(exe);
    const run = b.addRunArtifact(exe);
    run.has_side_effects = true;
    run.addPassthruArgs();
    b.step("run", "Run zig-http-bench (pass commands after --)").dependOn(&run.step);

    const tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = b.path("src/tests.zig"),
        .target = target,
        .optimize = chosen orelse .debug,
        .link_libc = true,
    }) });
    const bins = b.addOptions();
    bins.addOptionPath("cli", exe.getEmittedBin());
    tests.root_module.addOptions("bins", bins);
    const run_tests = b.addRunArtifact(tests);
    run_tests.has_side_effects = true;
    const test_step = b.step("test", "Run unit tests, local CLI integration tests and version checks");
    test_step.dependOn(&run_tests.step);

    if (b.lazyDependency("package_version", .{
        .target = b.graph.host,
        .optimize = chosen orelse .debug,
    })) |package_version| {
        const updater = package_version.artifact("zig-package-version");
        const run_version = b.addRunArtifact(updater);
        run_version.setCwd(b.path("."));
        run_version.addPassthruArgs();
        b.step("version", "Read or set the package version").dependOn(&run_version.step);

        const check_version = b.addRunArtifact(updater);
        check_version.setCwd(b.path("."));
        check_version.addArg("get");
        check_version.expectStdOutEqual(@import("src/version.zig").version ++ "\n");
        check_version.has_side_effects = true;

        const version_tests = b.addTest(.{ .root_module = package_version.module("package_version") });
        const test_version = b.step("test-package-version", "Check release fields and run the version helper tests");
        test_version.dependOn(&check_version.step);
        test_version.dependOn(&b.addRunArtifact(version_tests).step);
        test_step.dependOn(test_version);
    }
}
