//! Historical comparisons use repetition numbers rather than interleaving.
//! Reject partial or mismatched inputs before emitting anything to stdout.
const std = @import("std");
const common = @import("common.zig");
const runner = @import("runner.zig");
const Phase = runner.Phase;
const Text = []const u8;
const Allocator = std.mem.Allocator;

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

fn compatible(a: Phase, b: Phase) bool {
    return eq(a.client_cpus orelse "", b.client_cpus orelse "") and eq(a.workload, b.workload) and eq(a.method, b.method) and eq(a.phase, b.phase) and a.seed == b.seed and a.clients == b.clients and a.duration_ms == b.duration_ms and a.keep_alive == b.keep_alive and a.expect_status == b.expect_status and a.timeout_ms == b.timeout_ms and a.offered_rps == b.offered_rps and a.scheduled_requests == b.scheduled_requests and a.paired_run_id == b.paired_run_id and a.pairs_total == b.pairs_total and a.scenario_count == b.scenario_count;
}

fn parse(a: Allocator, data: Text) ![]Phase {
    var phases: std.ArrayList(Phase) = .empty;
    var records = std.mem.tokenizeScalar(u8, data, '\n');
    while (records.next()) |line| {
        if (line.len > 16 * 1024 or phases.items.len >= 12800) return error.InvalidRecord;
        const p = try std.json.parseFromSliceLeaky(Phase, a, line, .{});
        if (p.paired or !eq(p.record_type, "phase") or !eq(p.build, "candidate") or
            p.pairs_total == 0 or p.pairs_total > 100 or p.scenario_count == 0 or p.scenario_count > 64 or
            !std.math.isFinite(p.rps) or p.workload.len == 0 or p.workload.len > 96)
            return error.InvalidRecord;
        if (p.ok and (p.successes == 0 or p.rps <= 0 or p.errors_by_stage.total() != 0 or p.attempts != p.successes or
            (p.scheduled_requests != 0 and p.scheduled_requests != p.successes))) return error.InvalidRecord;
        try phases.append(a, p);
    }
    if (phases.items.len == 0) return error.EmptyInput;
    const items = phases.items;
    const first = items[0];
    var next: usize = 0;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (0..first.scenario_count) |_| {
        if (next >= items.len) return error.MissingPairs;
        const name = items[next].workload;
        if ((try seen.getOrPut(a, name)).found_existing) return error.DuplicateScenarioName;
        const warm = eq(items[next].phase, "warmup");
        const start = next;
        for (0..first.pairs_total) |id| {
            const phases_per_round: usize = if (warm) 2 else 1;
            for (0..phases_per_round) |j| {
                if (next >= items.len) return error.MissingPairs;
                const p = items[next];
                if (p.pairs_total != first.pairs_total or p.scenario_count != first.scenario_count or !eq(p.workload, name) or
                    p.paired_run_id != id or !eq(p.phase, if (warm and j == 0) "warmup" else "measure")) return error.MissingPairs;
                var expected = items[start + j];
                expected.paired_run_id = id;
                if (!compatible(expected, p)) return error.MismatchedWorkloads;
                next += 1;
            }
        }
    }
    if (next != items.len) return error.MissingPairs;
    return items;
}

pub fn run(io: std.Io, gpa: Allocator, args: []const Text) !void {
    if (args.len != 2) return error.InvalidArgument;
    var storage = std.heap.ArenaAllocator.init(gpa);
    defer storage.deinit();
    const a = storage.allocator();
    var runs: [2][]Phase = undefined;
    for (args, &runs) |path, *phases| {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(32 * 1024 * 1024));
        phases.* = try parse(a, bytes);
    }
    if (runs[0].len != runs[1].len) return error.MissingPairs;
    for (runs[0], runs[1]) |base, cand| if (!compatible(base, cand)) return error.MismatchedWorkloads;
    var out = common.NdjsonStdout{ .io = io };
    var pairs: [100]runner.Pair = undefined;
    var healthy = [_]bool{ true, true };
    var failed = false;
    var workload_index: usize = 0;
    for (runs[0], runs[1]) |before, after| {
        const measured = eq(before.phase, "measure");
        for ([_]Phase{ before, after }, 0..) |raw, i| {
            var p = raw;
            p.paired = true;
            p.build = if (i == 0) "baseline" else "candidate";
            p.order_index = i;
            healthy[i] = healthy[i] and p.ok;
            if (!healthy[i]) failed = true;
            try out.write(gpa, p);
            if (measured) {
                pairs[p.paired_run_id][i] = runner.Sample.from(p);
                pairs[p.paired_run_id][i].ok = healthy[i];
                healthy[i] = true;
            }
        }
        if (measured and before.paired_run_id + 1 == before.pairs_total) {
            var summary = try runner.summarize(gpa, pairs[0..before.pairs_total], before.workload, before.seed +% workload_index);
            summary.collection = "saved_runs";
            try out.write(gpa, summary);
            workload_index += 1;
        }
    }
    common.logStderr(io, "Compared {d} saved workloads. Separate runs cannot isolate run-order effects.\n", .{workload_index});
    if (failed) return error.FailedRun;
}
