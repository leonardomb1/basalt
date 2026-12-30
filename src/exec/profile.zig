//! The actuals `EXPLAIN ANALYZE` prints: one node per plan operator, its time, rows
//! and batches summed over every chain that ran it, and the same figures per lane, so
//! a lane that did the work of seven others shows as the spread between them.
//!
//! A node is named by the stage it was built from (`Stats.at`, the stage's position,
//! stamped as the plan builds), the operator kind it became, and its path from the
//! chain's root, so the chains a parallel path builds for one pipeline, one per unit
//! of work on any thread, fold node by node. The path is needed besides the stage: a
//! chain of joins, or a union's branches, are operators of one kind one stage built.
//! The tree's shape is the first chain's.
//!
//! Nothing here runs per batch. A chain is folded once, when its unit of work is
//! done (`absorb`, under a mutex), from the counters `Op.next` keeps anyway, and a
//! run without `EXPLAIN ANALYZE` has no profile at all, so it pays nothing. A lane is
//! the thread that folded the chain, numbered as first seen.
//!
//! Every request a source is sent is recorded as it goes out (`request`). A scan holds
//! its read's request and claims it when its chain is folded, so the query prints on
//! that scan. A request no scan claimed, a discovery, a schema probe, a lookup, a read
//! opened and let go, becomes a node of its own in a tree outside the plan (`settle`),
//! in the order it ran, so each request the run made shows once. A chain run for what
//! the plan needs, a discovery query or a query LET, is a step of the same tree, and so
//! is what the layers below the run report through `tracer`: a listing, a table log's
//! replay with what it read as its children, a Parquet footer.

const std = @import("std");
const platform = @import("../base/platform.zig");
const trace = @import("../base/iotrace.zig");
const ast = @import("../lang/ast.zig");
const op = @import("op.zig");
const print = @import("../lang/print.zig");

pub const Kind = std.meta.Tag(op.Op);

pub const Id = struct { at: u64, kind: Kind, path: u64 = root_path, scope: u64 = 0 };

const root_path: u64 = 1;
const below_path: u64 = 2;
const under_path: u64 = 3;

const Said = struct { at: u64, kind: Kind, scope: u64 = 0 };

/// The name of the scan a parallel breaker's tail reads: the lanes' partial results,
/// merged. No stage stands for it, and the stage it follows shares its position with
/// the pipeline's read.
pub const merged_at: u64 = std.math.maxInt(u64);

/// The name of the scan a breaker past its memory groups its rows from: the ones its
/// lanes partitioned to disk by key, whose own chain stands under it.
pub const parted_at: u64 = std.math.maxInt(u64) - 1;

/// The name of the scan the lanes read the rows of the join built from the stage at `at`
/// by, once its two sides are partitioned to disk and joined a partition at a time. No
/// stage has the bit, the first of the file's in `keyOf`.
pub fn joinedAt(at: u64) u64 {
    return at | 1 << 63;
}

fn childPath(parent: Id, i: usize) u64 {
    var h = std.hash.Wyhash.init(parent.path);
    h.update(std.mem.asBytes(&parent.at));
    h.update(std.mem.asBytes(&parent.kind));
    h.update(std.mem.asBytes(&i));
    return h.final();
}

pub const Role = enum { input, probe, build };

/// An input of a node; `nested` unless it ran outside the node's timer (a build
/// side made before the lanes, the lanes under a merge), so the node's own time
/// keeps it.
pub const Child = struct { id: Id, role: Role, nested: bool = true };

pub const Tally = struct {
    ns: u64 = 0,
    rows: u64 = 0,
    calls: u64 = 0,

    pub fn add(self: *Tally, o: Tally) void {
        self.ns += o.ns;
        self.rows += o.rows;
        self.calls += o.calls;
    }
};

pub const Unit = op.Unit;
pub const Fact = op.Fact;
pub const Request = op.Request;

const outside_plan = "outside the plan";

/// The phase of a lane pass that outgrew `--op-memory`, the run starting over on disk.
pub const given_up = "read until past --op-memory, then start over on disk";

/// The phase of a run into memory that held more than it may, the plan then run without it.
pub const too_many = "read into memory until too many, then plan without it";
const request_scope: u64 = std.math.maxInt(u64);

const Step = struct { tree: []const u8, id: ?Id = null, request: ?*Request = null };

pub const Node = struct {
    id: Id,
    children: []const Child = &.{},
    total: Tally = .{},
    lanes: std.ArrayListUnmanaged(Tally) = .empty,
    facts: std.ArrayListUnmanaged(Fact) = .empty,
    note: []const u8 = "",
    label: []const u8 = "",
    request: ?*Request = null,
    chains: u64 = 0,
    varies: u32 = 0,

    /// The node's own time, its inputs' taken out: a pull pipeline nests a child's
    /// `next` inside its parent's.
    pub fn exclusive(self: *const Node, p: *const Profile) u64 {
        var kids: u64 = 0;
        for (self.children) |c| if (c.nested) if (p.nodes.getPtr(c.id)) |k| {
            kids += k.total.ns;
        };
        return self.total.ns -| kids;
    }

    /// `exclusive` on one lane.
    pub fn laneExclusive(self: *const Node, p: *const Profile, lane: usize) u64 {
        const own = if (lane < self.lanes.items.len) self.lanes.items[lane].ns else 0;
        var kids: u64 = 0;
        for (self.children) |c| if (c.nested) if (p.nodes.getPtr(c.id)) |k| {
            if (lane < k.lanes.items.len) kids += k.lanes.items[lane].ns;
        };
        return own -| kids;
    }

    /// Rows into the node: what its inputs produced, a join's probe side only, or for
    /// a scan what it read.
    pub fn rowsIn(self: *const Node, p: *const Profile) u64 {
        if (self.children.len == 0) return self.total.rows;
        var n: u64 = 0;
        for (self.children) |c| if (c.role != .build) if (p.nodes.getPtr(c.id)) |k| {
            n += k.total.rows;
        };
        return n;
    }

    pub fn fact(self: *const Node, name: []const u8) ?u64 {
        for (self.facts.items) |f| if (std.mem.eql(u8, f.name, name)) return f.value;
        return null;
    }
};

/// A named slice of the run outside any operator: opening the sink, a parallel
/// merge, writing the result.
pub const Phase = struct { name: []const u8, ns: u64 };

pub const Profile = struct {
    gpa: std.mem.Allocator,
    mtx: std.Thread.Mutex = .{},
    nodes: std.AutoArrayHashMapUnmanaged(Id, Node) = .empty,
    roots: std.ArrayListUnmanaged(Id) = .empty,
    threads: std.AutoArrayHashMapUnmanaged(std.Thread.Id, void) = .empty,
    details: std.AutoHashMapUnmanaged(Said, []const u8) = .empty,
    phases: std.ArrayListUnmanaged(Phase) = .empty,
    steps: std.ArrayListUnmanaged(Step) = .empty,
    tree: []const u8 = outside_plan,
    settled: bool = false,
    rows_merged: usize = 1,
    sink_bytes: platform.Atomic(u64) = .init(0),
    sent_at: std.AutoHashMapUnmanaged(Said, []const u8) = .empty,
    /// The stage an operator with no position of its own was built for, by kind: a
    /// lane's scan opens over a morsel of the pipeline's read, and its aggregate,
    /// top-N, distinct or join are built outside the planner, from the one stage of
    /// that kind the lane shape allows.
    fallback: std.EnumArray(Kind, u64) = .initFill(0),
    /// How the pipeline ran, as the run chose: `serial`, `parquet morsel-parallel`, ...
    path: []const u8 = "serial",
    /// The run of a pipeline that executes in several separate runs over one stage
    /// list, a split union's branches: its nodes and their descriptions are kept
    /// apart from another run's of the same shape. 0 outside any.
    scope: u64 = 0,
    /// The scope each `aside` one was opened in, whose descriptions it takes.
    within: std.AutoHashMapUnmanaged(u64, u64) = .empty,

    pub fn init(gpa: std.mem.Allocator) Profile {
        return .{ .gpa = gpa };
    }

    fn freeNode(self: *Profile, n: *Node) void {
        n.lanes.deinit(self.gpa);
        n.facts.deinit(self.gpa);
        self.gpa.free(n.children);
        self.gpa.free(n.note);
        self.gpa.free(n.label);
    }

    pub fn deinit(self: *Profile) void {
        for (self.nodes.values()) |*n| self.freeNode(n);
        self.nodes.deinit(self.gpa);
        self.roots.deinit(self.gpa);
        self.threads.deinit(self.gpa);
        var dt = self.details.valueIterator();
        while (dt.next()) |d| self.gpa.free(d.*);
        self.details.deinit(self.gpa);
        self.within.deinit(self.gpa);
        self.phases.deinit(self.gpa);
        for (self.steps.items) |s| if (s.request) |r| {
            self.gpa.free(r.label);
            self.gpa.free(r.text);
            self.gpa.destroy(r);
        };
        self.steps.deinit(self.gpa);
        var st = self.sent_at.valueIterator();
        while (st.next()) |t| self.gpa.free(t.*);
        self.sent_at.deinit(self.gpa);
    }

    /// Records a request as it goes out, in the order the run makes them.
    pub fn request(self: *Profile, purpose: Request.Purpose, label: []const u8, text: []const u8) !*Request {
        self.mtx.lock();
        defer self.mtx.unlock();
        return self.addRequest(purpose, label, text, null);
    }

    fn addRequest(self: *Profile, purpose: Request.Purpose, label: []const u8, text: []const u8, parent: ?*Request) !*Request {
        const r = try self.gpa.create(Request);
        errdefer self.gpa.destroy(r);
        const l = try self.gpa.dupe(u8, label);
        errdefer self.gpa.free(l);
        const t = try self.gpa.dupe(u8, text);
        errdefer self.gpa.free(t);
        r.* = .{ .purpose = purpose, .label = l, .text = t, .parent = parent };
        try self.steps.append(self.gpa, .{ .tree = self.tree, .request = r });
        return r;
    }

    /// Request `r` named anew as `text`, counting `n`: a node whose text grows as the
    /// statement goes on (what it took from a session's catalog cache).
    pub fn relabel(self: *Profile, r: *Request, text: []const u8, n: u64) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const l = try self.gpa.dupe(u8, text);
        errdefer self.gpa.free(l);
        const t = try self.gpa.dupe(u8, text);
        self.gpa.free(r.label);
        self.gpa.free(r.text);
        r.label = l;
        r.text = t;
        r.rows = n;
    }

    /// Where the layers below the run report what they do while this profile collects.
    pub fn tracer(self: *Profile) trace.Tracer {
        return .{ .ptr = self, .begin = traceBegin, .end = traceEnd };
    }

    fn traceBegin(ptr: *anyopaque, kind: trace.Kind, what: []const u8, parent: ?*anyopaque) ?*anyopaque {
        const self: *Profile = @ptrCast(@alignCast(ptr));
        self.mtx.lock();
        defer self.mtx.unlock();
        const up: ?*Request = if (parent) |x| @ptrCast(@alignCast(x)) else null;
        const purpose: Request.Purpose = switch (kind) {
            inline else => |k| @field(Request.Purpose, @tagName(k)),
        };
        if (purpose.merges()) for (self.steps.items) |s| if (s.request) |r| if (r.purpose == purpose and r.parent == up) {
            self.widen(r, what) catch return null;
            return r;
        };
        return self.addRequest(purpose, "", what, up) catch null;
    }

    fn traceEnd(ptr: *anyopaque, token: *anyopaque, ns: u64, items: u64) void {
        const self: *Profile = @ptrCast(@alignCast(ptr));
        const r: *Request = @ptrCast(@alignCast(token));
        self.mtx.lock();
        defer self.mtx.unlock();
        r.ns += ns;
        r.rows += items;
        r.calls += 1;
    }

    /// A merged node's text covering `what` too: the folder both are under.
    fn widen(self: *Profile, r: *Request, what: []const u8) !void {
        if (std.mem.eql(u8, r.text, what)) return;
        const same = r.text[0 .. std.mem.indexOfDiff(u8, r.text, what) orelse r.text.len];
        const slash = std.mem.lastIndexOfScalar(u8, same, '/') orelse return;
        const t = try self.gpa.dupe(u8, same[0 .. slash + 1]);
        self.gpa.free(r.text);
        r.text = t;
    }

    /// Hands what `from` sent to `into`, reserved earlier by a read that opens late,
    /// so the query shows where the read's scan claims it.
    pub fn adoptRequest(self: *Profile, from: *Request, into: *Request) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        std.mem.swap([]const u8, &from.text, &into.text);
        from.claimed = true;
    }

    /// Folds a chain run for what the plan needs as a step of the tree before it.
    pub fn absorbStep(self: *Profile, root: op.Op) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const lane = try self.laneOfCaller();
        const id = try self.walk(root, lane, root_path, true);
        for (self.steps.items) |s| if (s.id) |have| if (std.meta.eql(have, id)) return;
        try self.steps.append(self.gpa, .{ .tree = self.tree, .id = id });
    }

    /// Makes the trees folded as the plan's (`absorb`) steps of the tree before it: what a
    /// step ran on a statement's path has no plan of its own to print under.
    pub fn rootsToSteps(self: *Profile) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.steps.ensureUnusedCapacity(self.gpa, self.roots.items.len);
        for (self.roots.items) |r| self.steps.appendAssumeCapacity(.{ .tree = self.tree, .id = r });
        self.roots.clearRetainingCapacity();
    }

    /// Node `id` reads through key ranges from here on, shown as `text`: the read
    /// opened to plan them goes back to being a request of its own.
    pub fn splitRead(self: *Profile, id: Id, text: []const u8) !void {
        self.mtx.lock();
        const n = self.nodes.getPtr(id);
        if (n) |node| if (node.request) |r| {
            r.claimed = false;
            node.request = null;
        };
        self.mtx.unlock();
        try self.sentOn(id.at, text);
    }

    /// What the lanes' scans of the stage at `read_at` send, 0 being the pipeline's
    /// read; they open outside the planner, so no scan holds a request.
    pub fn sentOnLanes(self: *Profile, read_at: u64, text: []const u8) !void {
        try self.sentOn(if (read_at == 0) self.fallback.get(.scan) else read_at, text);
    }

    fn sentOn(self: *Profile, at: u64, text: []const u8) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const e = try self.sent_at.getOrPut(self.gpa, .{ .at = at, .kind = .scan, .scope = self.scope });
        if (!e.found_existing) e.value_ptr.* = try self.gpa.dupe(u8, text);
    }

    /// What node `n` sent, as sent; empty for a node that sent nothing.
    pub fn sentOf(self: *const Profile, n: *const Node) []const u8 {
        if (self.sent_at.get(.{ .at = n.id.at, .kind = n.id.kind, .scope = n.id.scope })) |t| return t;
        const r = n.request orelse return "";
        return if (r.purpose.verb() == null) r.text else "";
    }

    /// What node `n` shows as its own besides figures: its label or stage text, then
    /// what it sent.
    fn shown(self: *const Profile, n: *const Node) [2][]const u8 {
        return .{ if (n.label.len > 0) n.label else self.detail(n.id), self.sentOf(n) };
    }

    /// Another run of the same plan added into this one, both settled: each node's
    /// figures summed, and a node counted as varying where the run showed other text
    /// (a loop row's own table or values). This one's text is the one kept.
    pub fn mergeFrom(self: *Profile, other: *const Profile) !void {
        var it = other.nodes.iterator();
        while (it.next()) |e| {
            const n = self.nodes.getPtr(e.key_ptr.*) orelse continue;
            const o = e.value_ptr;
            n.total.add(o.total);
            n.chains += o.chains;
            for (o.lanes.items, 0..) |t, i| {
                while (n.lanes.items.len <= i) try n.lanes.append(self.gpa, .{});
                n.lanes.items[i].add(t);
            }
            for (o.facts.items) |f| try addFact(self.gpa, &n.facts, f);
            const mine = self.shown(n);
            const theirs = other.shown(o);
            if (!std.mem.eql(u8, mine[0], theirs[0]) or !std.mem.eql(u8, mine[1], theirs[1])) n.varies += 1;
        }
        for (other.phases.items) |ph| try self.phase(ph.name, ph.ns);
        _ = self.sink_bytes.fetchAdd(other.sink_bytes.load(.monotonic), .monotonic);
        self.rows_merged += other.rows_merged;
    }

    /// Each request no scan claimed made a node, in the order they ran, one a span
    /// opened inside another under that one's.
    pub fn settle(self: *Profile) !void {
        if (self.settled) return;
        self.settled = true;
        for (self.steps.items, 1..) |*s, i| {
            const r = s.request orelse continue;
            if (r.claimed or r.text.len == 0) continue;
            const id = Id{ .at = i, .kind = .scan, .scope = request_scope };
            const label = switch (r.purpose) {
                .read => if (r.calls == 0) try std.fmt.allocPrint(self.gpa, "{s}, opened and not read", .{r.label}) else try self.gpa.dupe(u8, r.label),
                .probe => try std.fmt.allocPrint(self.gpa, "{s}, schema probe", .{r.label}),
                .discovery => try std.fmt.allocPrint(self.gpa, "{s}, discovery", .{r.label}),
                .lookup => try self.gpa.dupe(u8, r.label),
                else => try self.gpa.dupe(u8, r.text),
            };
            errdefer self.gpa.free(label);
            try self.nodes.put(self.gpa, id, .{ .id = id, .label = label, .request = r, .total = .{ .ns = r.ns, .rows = r.rows, .calls = r.calls }, .chains = 1 });
            if (r.parent == null) s.id = id else try self.underParent(r.parent.?, id);
        }
    }

    fn underParent(self: *Profile, parent: *Request, id: Id) !void {
        for (self.steps.items, 1..) |s, i| {
            if (s.request != parent) continue;
            const n = self.nodes.getPtr(.{ .at = i, .kind = .scan, .scope = request_scope }) orelse return;
            const kids = try self.gpa.alloc(Child, n.children.len + 1);
            @memcpy(kids[0..n.children.len], n.children);
            kids[n.children.len] = .{ .id = id, .role = .input };
            self.gpa.free(n.children);
            n.children = kids;
            return;
        }
    }

    /// The nodes made by a moment of the run, for `dropSince` and `giveUp`.
    pub const Mark = struct { nodes: usize = 0, at: ?std.time.Instant = null };

    pub fn mark(self: *Profile) Mark {
        self.mtx.lock();
        defer self.mtx.unlock();
        return .{ .nodes = self.nodes.count(), .at = std.time.Instant.now() catch null };
    }

    /// `dropSince` for a pass that outgrew what it may hold, whose time the summary says
    /// under `what`: the run spent it, and no operator of the plan did.
    pub fn giveUp(self: *Profile, since: Mark, what: []const u8) !void {
        self.dropSince(since);
        const t0 = since.at orelse return;
        try self.phase(what, (std.time.Instant.now() catch return).since(t0));
    }

    /// Forget the nodes made since `since` and the roots among them: a pass whose result
    /// was thrown away, the run then making it again another way. A request one of them
    /// had claimed was sent all the same, and shows on its own.
    pub fn dropSince(self: *Profile, since: Mark) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const at = since.nodes;
        if (at >= self.nodes.count()) return;
        for (self.nodes.values()[at..]) |*n| {
            if (n.request) |r| r.claimed = false;
            self.freeNode(n);
        }
        self.nodes.shrinkRetainingCapacity(at);
        var i: usize = 0;
        while (i < self.roots.items.len) {
            if (self.nodes.contains(self.roots.items[i])) i += 1 else _ = self.roots.orderedRemove(i);
        }
    }

    /// Fold a finished chain into the profile, on the lane of the calling thread, and
    /// return its root's id.
    pub fn absorb(self: *Profile, root: op.Op) !Id {
        return self.fold(root, true, root_path);
    }

    /// `absorb` for the lanes' chain a breaker's tail is grafted above (`graftLeaf`):
    /// its ids kept apart from the tail's, which may share a stage with it (a SELECT
    /// computes a window's arguments before it and projects after it).
    pub fn absorbBelow(self: *Profile, root: op.Op) !Id {
        return self.fold(root, true, below_path);
    }

    /// `absorb` for the chain that wrote the rows input `i` of the join at `at` reads back
    /// from disk: a join's two sides may be one binding, its stages the same.
    pub fn absorbInput(self: *Profile, root: op.Op, at: u64, i: usize) !Id {
        return self.fold(root, true, childPath(.{ .at = at, .kind = .join, .path = below_path }, i));
    }

    /// Adds `ns`, spent on writing what input `i` of `of` reads before it read any, to that
    /// input and to `of`, whose time holds its inputs': on no lane, being all of theirs.
    pub fn charge(self: *Profile, of: Id, i: usize, ns: u64) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const n = self.nodes.getPtr(of) orelse return;
        if (i >= n.children.len) return;
        n.total.ns += ns;
        if (self.nodes.getPtr(n.children[i].id)) |c| c.total.ns += ns;
    }

    /// Adds the `rows` node `id` gave that no lane's chain had to itself.
    pub fn gave(self: *Profile, id: Id, rows: u64) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        if (self.nodes.getPtr(id)) |n| n.total.rows += rows;
    }

    /// Put the chain rooted at `below` under input `i` of `of`, a scan, its time inside.
    pub fn graftInput(self: *Profile, of: Id, i: usize, below: Id) !void {
        const at = blk: {
            self.mtx.lock();
            defer self.mtx.unlock();
            const n = self.nodes.getPtr(of) orelse return;
            if (i >= n.children.len) return;
            break :blk n.children[i].id;
        };
        return self.graftUnder(at, below, true);
    }

    /// Put the join rooted at `join` under the scans its rows are read by (`joinedAt`).
    pub fn graftJoined(self: *Profile, join: Id) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.nodes.values()) |*n| {
            if (n.id.at != joinedAt(join.at) or n.id.kind != .scan or n.id.scope != self.scope) continue;
            self.dropRoot(join);
            if (n.children.len > 0) continue;
            const kids = try self.gpa.alloc(Child, 1);
            kids[0] = .{ .id = join, .role = .input, .nested = true };
            n.children = kids;
        }
    }

    /// `absorb` for a chain whose rows the lanes' own scan of `merged_at` pulls, a unit of
    /// them at a time (`runtime/lanes/grouped.zig`), kept apart from theirs until
    /// `graftScan` puts it there.
    pub fn absorbUnder(self: *Profile, root: op.Op) !Id {
        return self.fold(root, true, under_path);
    }

    /// The root folded by `absorbUnder`.
    pub fn rootUnder(self: *Profile) ?Id {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.roots.items) |r| if (r.path == under_path and r.scope == self.scope) return r;
        return null;
    }

    /// Put the chain rooted at `below` under the lanes' scan that pulled its rows, their
    /// time inside its own: not the scan at its own leaf, which the lanes' of a grouping
    /// of groups pull from in turn.
    pub fn graftScan(self: *Profile, below: Id) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.nodes.values()) |*n| {
            if (n.id.at != merged_at or n.id.kind != .scan or n.id.scope != self.scope or n.children.len > 0) continue;
            if (self.holds(below, n.id)) continue;
            const kids = try self.gpa.alloc(Child, 1);
            kids[0] = .{ .id = below, .role = .input, .nested = true };
            n.children = kids;
            return self.dropRoot(below);
        }
    }

    /// Whether the tree rooted at `root` has node `id`, which it then never goes under.
    fn holds(self: *const Profile, root: Id, id: Id) bool {
        if (std.meta.eql(root, id)) return true;
        const n = self.nodes.getPtr(root) orelse return false;
        for (n.children) |c| if (self.holds(c.id, id)) return true;
        return false;
    }

    /// Put the chain rooted at `more` beside the one rooted at `first`, under the scan that
    /// reads what both gave.
    pub fn graftBeside(self: *Profile, first: Id, more: Id) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.nodes.values()) |*n| for (n.children) |c| {
            if (!std.meta.eql(c.id, first)) continue;
            const kids = try self.gpa.alloc(Child, n.children.len + 1);
            @memcpy(kids[0..n.children.len], n.children);
            kids[n.children.len] = .{ .id = more, .role = .input, .nested = c.nested };
            self.gpa.free(n.children);
            n.children = kids;
            return self.dropRoot(more);
        };
    }

    /// Register a chain's shape and no figures: for a path that runs the operators'
    /// work without pulling them (the SQL split lanes apply a plan's filters and
    /// projections batch by batch), whose lanes then `credit` each node.
    pub fn shape(self: *Profile, root: op.Op) !Id {
        return self.fold(root, false, root_path);
    }

    fn fold(self: *Profile, root: op.Op, count: bool, path: u64) !Id {
        self.mtx.lock();
        defer self.mtx.unlock();
        const lane = try self.laneOfCaller();
        const id = try self.walk(root, lane, path, count);
        for (self.roots.items) |r| if (std.meta.eql(r, id)) return id;
        try self.roots.append(self.gpa, id);
        return id;
    }

    /// Add `t` to node `id`, on the lane of the calling thread.
    pub fn credit(self: *Profile, id: Id, t: Tally) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const lane = try self.laneOfCaller();
        const n = self.nodes.getPtr(id) orelse return;
        try addTally(self.gpa, n, lane, t);
    }

    /// The ids of a linear chain, root first, down its first inputs to the scan.
    pub fn chainIds(self: *const Profile, root: Id, buf: []Id) []const Id {
        var n: usize = 0;
        var cur: ?Id = root;
        while (cur) |id| {
            if (n == buf.len) break;
            buf[n] = id;
            n += 1;
            const node = self.nodes.getPtr(id) orelse break;
            cur = if (node.children.len > 0) node.children[0].id else null;
        }
        return buf[0..n];
    }

    /// Put the chain rooted at `below` under the leaf of the chain rooted at `above`:
    /// a parallel aggregate's merged groups are the scan its tail reads.
    pub fn graftLeaf(self: *Profile, above: Id, below: Id) !void {
        return self.graftUnder(above, below, false);
    }

    /// `graftLeaf` for a chain the leaf pulls itself, its time inside the leaf's.
    pub fn graftPulled(self: *Profile, above: Id, below: Id) !void {
        return self.graftUnder(above, below, true);
    }

    fn graftUnder(self: *Profile, above: Id, below: Id, nested: bool) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        if (self.holds(above, below)) return self.dropRoot(below);
        var cur = above;
        while (self.nodes.getPtr(cur)) |n| {
            if (n.children.len == 0) {
                if (self.holds(below, n.id)) return;
                const kids = try self.gpa.alloc(Child, 1);
                kids[0] = .{ .id = below, .role = .input, .nested = nested };
                n.children = kids;
                self.dropRoot(below);
                return;
            }
            cur = n.children[0].id;
        }
    }

    /// Put the chain rooted at `build` under the joins built from the stage at
    /// `join_at` that have no build side of their own: a lane's join probes an index
    /// built once, before the lanes.
    pub fn graftBuild(self: *Profile, join_at: u64, build: Id) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        const at = if (join_at == 0) self.fallback.get(.join) else join_at;
        var grafted = false;
        for (self.nodes.values()) |*n| {
            if (n.id.kind != .join or n.id.at != at or n.id.scope != self.scope or n.children.len != 1) continue;
            const kids = try self.gpa.alloc(Child, 2);
            kids[0] = n.children[0];
            kids[1] = .{ .id = build, .role = .build, .nested = false };
            self.gpa.free(n.children);
            n.children = kids;
            grafted = true;
        }
        if (grafted) self.dropRoot(build);
    }

    /// The first root folded whose operator is `kind`, but for one whose rows the lanes pull
    /// (`absorbUnder`).
    pub fn rootOf(self: *Profile, kind: Kind) ?Id {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.roots.items) |r| if (r.kind == kind and r.scope == self.scope and r.path != under_path) return r;
        return null;
    }

    /// The root folded whose operator is `kind`, built from the stage at `at`.
    pub fn rootAt(self: *Profile, kind: Kind, at: u64) ?Id {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.roots.items) |r| if (r.kind == kind and r.at == at and r.scope == self.scope) return r;
        return null;
    }

    /// `rootOf`, no root any more: a breaker whose rows are handed on to another of its
    /// kind, until `graftScan` puts it under that one or `giveBack` where it was.
    pub fn takeRoot(self: *Profile, kind: Kind) ?Id {
        const id = self.rootOf(kind) orelse return null;
        self.mtx.lock();
        defer self.mtx.unlock();
        self.dropRoot(id);
        return id;
    }

    pub fn giveBack(self: *Profile, root: Id) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.roots.append(self.gpa, root);
    }

    fn dropRoot(self: *Profile, id: Id) void {
        for (self.roots.items, 0..) |r, i| if (std.meta.eql(r, id)) {
            _ = self.roots.orderedRemove(i);
            return;
        };
    }

    fn laneOfCaller(self: *Profile) !usize {
        const t = try self.threads.getOrPut(self.gpa, std.Thread.getCurrentId());
        return t.index;
    }

    /// Folds `node`, found at `path` below its chain's root, and returns its id. A scan
    /// takes the time its source took to open, once, as its pulls never see it.
    fn walk(self: *Profile, node: op.Op, lane: usize, path: u64, count: bool) std.mem.Allocator.Error!Id {
        const st = node.stats();
        const at = if (st.at == 0) self.fallback.get(node) else st.at;
        const id = Id{ .at = at, .kind = node, .path = path, .scope = self.scope };

        const kids = try self.kidsOf(node, id, lane, count);
        if (self.nodes.contains(id)) {
            self.gpa.free(kids);
        } else {
            errdefer self.gpa.free(kids);
            const note = try self.gpa.dupe(u8, node.note());
            errdefer self.gpa.free(note);
            const label = try self.gpa.dupe(u8, node.label());
            errdefer self.gpa.free(label);
            try self.nodes.put(self.gpa, id, .{ .id = id, .children = kids, .note = note, .label = label });
        }
        const n = self.nodes.getPtr(id).?;
        if (node == .scan) if (node.scan.request) |r| {
            r.claimed = true;
            if (n.request == null) n.request = r;
        };
        if (!count) return id;
        var own = Tally{ .ns = st.ns, .rows = st.rows, .calls = st.calls };
        if (node == .scan) if (node.scan.request) |r| {
            own.ns += r.open_ns;
            r.open_ns = 0;
        };
        try addTally(self.gpa, n, lane, own);
        var facts_buf: [16]Fact = undefined;
        for (node.facts(&facts_buf)) |f| try addFact(self.gpa, &n.facts, f);
        return id;
    }

    /// `node`'s inputs, folded, as many as it has.
    fn kidsOf(self: *Profile, node: op.Op, id: Id, lane: usize, count: bool) std.mem.Allocator.Error![]Child {
        const len: usize = switch (node) {
            .scan => 0,
            .join => |j| 1 + @as(usize, @intFromBool(j.build != null)),
            .nl_join => |j| 1 + @as(usize, @intFromBool(j.build != null)),
            .asof_join => |j| 1 + @as(usize, @intFromBool(j.build != null)),
            .union_ => |u| u.children.len,
            else => 1,
        };
        const kids = try self.gpa.alloc(Child, len);
        errdefer self.gpa.free(kids);
        switch (node) {
            .scan => {},
            .join => |j| {
                kids[0] = .{ .id = try self.walk(j.probe, lane, childPath(id, 0), count), .role = .probe };
                if (j.build) |b| kids[1] = .{ .id = try self.walk(b, lane, childPath(id, 1), count), .role = .build };
            },
            .nl_join => |j| {
                kids[0] = .{ .id = try self.walk(j.probe, lane, childPath(id, 0), count), .role = .probe };
                if (j.build) |b| kids[1] = .{ .id = try self.walk(b, lane, childPath(id, 1), count), .role = .build };
            },
            .asof_join => |j| {
                kids[0] = .{ .id = try self.walk(j.probe, lane, childPath(id, 0), count), .role = .probe };
                if (j.build) |b| kids[1] = .{ .id = try self.walk(b, lane, childPath(id, 1), count), .role = .build };
            },
            .union_ => |u| for (u.children, kids, 0..) |c, *k, i| {
                k.* = .{ .id = try self.walk(c, lane, childPath(id, i), count), .role = .input };
            },
            inline else => |o| kids[0] = .{ .id = try self.walk(o.child, lane, childPath(id, 0), count), .role = .input },
        }
        return kids;
    }

    /// Text shown beside the `kind` operators built from the stage at `at`; the
    /// first wins. Keyed by kind as well: the stages one SELECT parses into share
    /// its position, so the read and the aggregate over it are told apart by kind.
    pub fn describe(self: *Profile, at: u64, kind: Kind, text: []const u8) !void {
        if (at == 0 or text.len == 0) return;
        self.mtx.lock();
        defer self.mtx.unlock();
        const e = try self.details.getOrPut(self.gpa, .{ .at = at, .kind = kind, .scope = self.scope });
        if (!e.found_existing) e.value_ptr.* = try self.gpa.dupe(u8, text);
    }

    /// `describe` over what was said first, for a stage the run took another way.
    pub fn redescribe(self: *Profile, at: u64, kind: Kind, text: []const u8) !void {
        {
            self.mtx.lock();
            defer self.mtx.unlock();
            if (self.details.fetchRemove(.{ .at = at, .kind = kind, .scope = self.scope })) |e| self.gpa.free(e.value);
        }
        return self.describe(at, kind, text);
    }

    pub fn detail(self: *const Profile, id: Id) []const u8 {
        var scope = id.scope;
        while (true) {
            if (self.details.get(.{ .at = id.at, .kind = id.kind, .scope = scope })) |text| return text;
            scope = self.within.get(scope) orelse return "";
        }
    }

    /// Keeps what runs from here on apart from what ran over the same stages before, a
    /// second read of one input, until the caller puts back the scope returned.
    pub fn aside(self: *Profile) !u64 {
        self.mtx.lock();
        defer self.mtx.unlock();
        const outer = self.scope;
        const apart = std.hash.Wyhash.hash(outer, "aside");
        try self.within.put(self.gpa, apart, outer);
        self.scope = apart;
        return outer;
    }

    pub fn phase(self: *Profile, name: []const u8, ns: u64) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        for (self.phases.items) |*p| if (std.mem.eql(u8, p.name, name)) {
            p.ns += ns;
            return;
        };
        try self.phases.append(self.gpa, .{ .name = name, .ns = ns });
    }

    pub fn laneCount(self: *const Profile) usize {
        return self.threads.count();
    }
};

fn addTally(gpa: std.mem.Allocator, n: *Node, lane: usize, t: Tally) !void {
    n.total.add(t);
    n.chains += 1;
    while (n.lanes.items.len <= lane) try n.lanes.append(gpa, .{});
    n.lanes.items[lane].add(t);
}

fn addFact(gpa: std.mem.Allocator, list: *std.ArrayListUnmanaged(Fact), f: Fact) !void {
    for (list.items) |*have| if (std.mem.eql(u8, have.name, f.name)) {
        have.value = switch (f.fold) {
            .sum => have.value + f.value,
            .max => @max(have.value, f.value),
        };
        return;
    };
    try list.append(gpa, f);
}

/// The operators a stage of this kind can become.
pub fn kindsOf(node: std.meta.Tag(ast.Stage.Node)) []const Kind {
    return switch (node) {
        .read => &.{.scan},
        .union_ => &.{.union_},
        .filter => &.{.filter},
        .select => &.{.project},
        .limit => &.{.limit},
        .distinct => &.{.distinct},
        .sort => &.{ .sort, .top_n },
        .window => &.{.window},
        .aggregate => &.{.aggregate},
        .join => &.{ .join, .nl_join, .asof_join },
        .explode => &.{.explode},
        .lookup => &.{.lookup},
        .ref, .write => &.{},
    };
}

/// A stage's position as a node name: never 0 for a parsed stage, whose line starts at 1.
pub fn keyOf(pos: ast.Pos) u64 {
    return (@as(u64, pos.file) << 48) | (@as(u64, pos.line) << 24) | @as(u64, pos.col);
}

/// What `EXPLAIN ANALYZE` prints beside an operator built from `st`, in SQL: the
/// predicate, the keys, the columns. A read is labelled by the caller, which knows
/// the connection behind it.
pub fn stageText(arena: std.mem.Allocator, st: ast.Stage) ![]const u8 {
    var out = std.Io.Writer.Allocating.init(arena);
    const w = &out.writer;
    switch (st.node) {
        .read, .ref => {},
        .union_ => |u| try w.print("{d} branches", .{u.branches.len}),
        .filter => |p| try print.expr(w, p),
        .select => |items| try selectText(w, items),
        .limit => |l| {
            if (l.count != std.math.maxInt(u64)) try w.print("{d}", .{l.count}) else try w.writeAll("all");
            if (l.offset > 0) try w.print(" offset {d}", .{l.offset});
        },
        .distinct => |d| if (d.on) |on| {
            try w.writeAll("on ");
            for (on, 0..) |q, i| {
                if (i > 0) try w.writeAll(", ");
                try print.name(w, q);
            }
        },
        .sort => |s| try sortText(w, s),
        .window => |wd| try w.writeAll(try ast.windowDetail(arena, wd)),
        .aggregate => |ag| {
            if (ag.by_rest != null) try w.writeAll("by the other columns; ");
            if (ag.by.len > 0) {
                try w.writeAll("by ");
                for (ag.by, 0..) |q, i| {
                    if (i > 0) try w.writeAll(", ");
                    try print.name(w, q);
                }
                try w.writeAll("; ");
            }
            for (ag.aggs, 0..) |a, i| {
                if (i > 0) try w.writeAll(", ");
                try w.print("{s}(", .{@tagName(a.func)});
                if (a.distinct) try w.writeAll("DISTINCT ");
                if (a.arg) |e| try print.expr(w, e) else try w.writeByte('*');
                try w.writeByte(')');
            }
        },
        .join => |j| {
            try w.writeAll(switch (j.kind) {
                .asof => "inner",
                .asof_left => "left",
                else => @tagName(j.kind),
            });
            for (j.left_keys, j.right_keys, 0..) |l, r, i| {
                try w.writeAll(if (i == 0) " on " else " and ");
                try print.name(w, l);
                try w.writeAll(" = ");
                try print.name(w, r);
            }
            if (j.asof) |a| {
                try w.writeAll(if (j.left_keys.len == 0) " on " else " and ");
                try print.name(w, a.left);
                try w.print(" {s} ", .{ast.Asof.text(a.op)});
                try print.name(w, a.right);
            }
            if (j.right_filter) |f| {
                try w.writeAll(if (j.left_keys.len == 0 and j.asof == null) " on " else " and ");
                try print.expr(w, f);
            }
        },
        .explode => |ex| try w.writeAll(ex.field),
        .lookup => |lk| {
            try w.print("{s}(", .{lk.name});
            for (lk.args, 0..) |e, i| {
                if (i > 0) try w.writeAll(", ");
                try print.expr(w, e);
            }
            try w.writeByte(')');
        },
        .write => {},
    }
    return out.written();
}

/// `stageText` of a sort fused with its limit into a top-N.
pub fn topNText(arena: std.mem.Allocator, s: ast.Sort, lim: ast.Limit) ![]const u8 {
    var out = std.Io.Writer.Allocating.init(arena);
    const w = &out.writer;
    try w.print("{d}", .{lim.count});
    if (lim.offset > 0) try w.print(" offset {d}", .{lim.offset});
    try w.writeAll(" by ");
    try sortText(w, s);
    return out.written();
}

fn sortText(w: *std.Io.Writer, s: ast.Sort) !void {
    for (s.keys, 0..) |k, i| {
        if (i > 0) try w.writeAll(", ");
        try print.name(w, k.field);
        if (k.desc) try w.writeAll(" DESC");
        try w.writeAll(k.nullsLabel());
    }
}

/// The output columns, the first few and a count of the rest: a 300-column SELECT
/// would bury the tree.
fn selectText(w: *std.Io.Writer, items: []const ast.SelectItem) !void {
    const shown = 6;
    for (items[0..@min(items.len, shown)], 0..) |it, i| {
        if (i > 0) try w.writeAll(", ");
        switch (it) {
            .star, .star_of => try w.writeByte('*'),
            .star_except => try w.writeAll("* except ..."),
            .star_rename => try w.writeAll("* rename ..."),
            .star_replace => try w.writeAll("* replace ..."),
            .field => |q| try print.name(w, q),
            .computed => |c| {
                try print.expr(w, c.expr);
                try w.print(" AS {s}", .{c.name});
            },
        }
    }
    if (items.len > shown) try w.print(", ... (+{d})", .{items.len - shown});
}

const testing = std.testing;

test "profile: two lanes' chains of one stage fold into one node, with each lane's share" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    p.fallback.set(.scan, 7);
    const Lane = struct {
        fn run(prof: *Profile, rows: u64) !void {
            var scan = op.Scan{ .src = undefined };
            scan.stats = .{ .ns = 100 * rows, .rows = rows, .calls = 2 };
            var f = op.Filter{ .child = .{ .scan = &scan }, .pred = undefined, .back = testing.allocator };
            f.stats = .{ .at = 9, .ns = 150 * rows, .rows = rows / 2, .calls = 2 };
            _ = try prof.absorb(.{ .filter = &f });
        }
    };
    const t = try std.Thread.spawn(.{}, Lane.run, .{ &p, 10 });
    t.join();
    try Lane.run(&p, 30);

    try testing.expectEqual(@as(usize, 2), p.laneCount());
    try testing.expectEqual(@as(usize, 1), p.roots.items.len);
    const f = p.nodes.getPtr(.{ .at = 9, .kind = .filter }).?;
    try testing.expectEqual(@as(u64, 20), f.total.rows);
    try testing.expectEqual(@as(u64, 2), f.chains);
    try testing.expectEqual(@as(u64, 40), f.rowsIn(&p));
    try testing.expectEqual(@as(u64, 2000), f.exclusive(&p));
    try testing.expectEqual(@as(u64, 500), f.laneExclusive(&p, 0));
    try testing.expectEqual(@as(u64, 1500), f.laneExclusive(&p, 1));
    try testing.expectEqual(@as(usize, 1), f.children.len);
    try testing.expectEqual(@as(u64, 7), f.children[0].id.at);
}

test "profile: a union's branches built from one stage stay apart" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    var a = op.Scan{ .src = undefined };
    a.stats = .{ .at = 3, .rows = 1 };
    var b = op.Scan{ .src = undefined };
    b.stats = .{ .at = 3, .rows = 2 };
    const kids = [_]op.Op{ .{ .scan = &a }, .{ .scan = &b } };
    var u = op.Union{ .children = &kids };
    u.stats = .{ .at = 3, .rows = 3 };
    _ = try p.absorb(.{ .union_ = &u });
    const un = p.nodes.getPtr(.{ .at = 3, .kind = .union_ }).?;
    try testing.expectEqual(@as(usize, 2), un.children.len);
    try testing.expectEqual(@as(u64, 1), p.nodes.getPtr(un.children[0].id).?.total.rows);
    try testing.expectEqual(@as(u64, 2), p.nodes.getPtr(un.children[1].id).?.total.rows);
    try testing.expectEqual(@as(usize, 3), p.nodes.count());
}

test "profile: a union past 64 branches keeps every one" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    var scans: [80]op.Scan = undefined;
    var kids: [80]op.Op = undefined;
    for (&scans, &kids, 0..) |*sc, *k, i| {
        sc.* = .{ .src = undefined };
        sc.stats = .{ .at = 3, .rows = i };
        k.* = .{ .scan = sc };
    }
    var u = op.Union{ .children = &kids };
    u.stats = .{ .at = 3 };
    _ = try p.absorb(.{ .union_ = &u });
    const un = p.nodes.getPtr(.{ .at = 3, .kind = .union_ }).?;
    try testing.expectEqual(@as(usize, 80), un.children.len);
    try testing.expectEqual(@as(u64, 79 * 80 / 2), un.rowsIn(&p));
}

test "profile: separate runs of one stage list in their own scopes stay apart, each with its description" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    for ([_]u64{ 11, 22 }, [_][]const u8{ "csv a.csv", "csv b.csv" }, 1..) |rows, text, branch| {
        p.scope = branch;
        try p.describe(4, .scan, text);
        var scan = op.Scan{ .src = undefined };
        scan.stats = .{ .at = 4, .rows = rows };
        _ = try p.absorb(.{ .scan = &scan });
    }
    try testing.expectEqual(@as(usize, 2), p.roots.items.len);
    try testing.expectEqual(@as(u64, 11), p.nodes.getPtr(p.roots.items[0]).?.total.rows);
    try testing.expectEqual(@as(u64, 22), p.nodes.getPtr(p.roots.items[1]).?.total.rows);
    try testing.expectEqualStrings("csv a.csv", p.detail(p.roots.items[0]));
    try testing.expectEqualStrings("csv b.csv", p.detail(p.roots.items[1]));
}

test "profile: work grafted under a node ran outside its timer and is not taken from its own time" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    const sch = @import("../lang/types.zig").Schema{ .fields = &.{} };
    var bscan = op.Scan{ .src = undefined };
    bscan.stats = .{ .at = 5, .ns = 100 };
    const build = try p.absorb(.{ .scan = &bscan });
    var pscan = op.Scan{ .src = undefined };
    pscan.stats = .{ .at = 1, .ns = 30 };
    var j = op.Join{ .probe = .{ .scan = &pscan }, .build = null, .left_keys = &.{}, .right_keys = &.{}, .left_schema = &sch, .right_schema = &sch, .out_schema = &sch, .kind = .inner, .state = testing.allocator };
    j.stats = .{ .at = 2, .ns = 50 };
    const lane = try p.absorb(.{ .join = &j });
    try p.graftBuild(2, build);
    try testing.expectEqual(@as(u64, 20), p.nodes.getPtr(lane).?.exclusive(&p));
    try testing.expectEqual(@as(u64, 20), p.nodes.getPtr(lane).?.laneExclusive(&p, 0));

    var merged = op.Scan{ .src = undefined };
    merged.stats = .{ .ns = 40 };
    var tail = op.Filter{ .child = .{ .scan = &merged }, .pred = undefined, .back = testing.allocator };
    tail.stats = .{ .at = 3, .ns = 60 };
    const top = try p.absorb(.{ .filter = &tail });
    try p.graftLeaf(top, lane);
    const leaf = p.nodes.getPtr(top).?.children[0].id;
    try testing.expectEqual(@as(u64, 40), p.nodes.getPtr(leaf).?.exclusive(&p));
}

test "profile: a lane path's shared build side and its tail hang under the operators they meet" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    const sch = @import("../lang/types.zig").Schema{ .fields = &.{} };

    var bscan = op.Scan{ .src = undefined };
    bscan.stats = .{ .at = 5, .rows = 4 };
    const build = try p.absorb(.{ .scan = &bscan });

    var pscan = op.Scan{ .src = undefined };
    pscan.stats = .{ .at = 1, .rows = 10 };
    var j = op.Join{ .probe = .{ .scan = &pscan }, .build = null, .left_keys = &.{}, .right_keys = &.{}, .left_schema = &sch, .right_schema = &sch, .out_schema = &sch, .kind = .inner, .state = testing.allocator };
    j.stats = .{ .at = 2, .rows = 6 };
    const lane = try p.absorb(.{ .join = &j });
    try p.graftBuild(2, build);

    var merged = op.Scan{ .src = undefined };
    var tail = op.Filter{ .child = .{ .scan = &merged }, .pred = undefined, .back = testing.allocator };
    tail.stats = .{ .at = 3, .rows = 2 };
    const top = try p.absorb(.{ .filter = &tail });
    try p.graftLeaf(top, lane);

    try testing.expectEqual(@as(usize, 1), p.roots.items.len);
    try testing.expect(std.meta.eql(top, p.roots.items[0]));
    const jn = p.nodes.getPtr(lane).?;
    try testing.expectEqual(@as(usize, 2), jn.children.len);
    try testing.expectEqual(Role.build, jn.children[1].role);
    try testing.expectEqual(@as(u64, 10), jn.rowsIn(&p));
}

test "profile: a path that does not pull its operators registers their shape and credits them" {
    var p = Profile.init(testing.allocator);
    defer p.deinit();
    var scan = op.Scan{ .src = undefined };
    scan.stats = .{ .at = 1 };
    var f = op.Filter{ .child = .{ .scan = &scan }, .pred = undefined, .back = testing.allocator };
    f.stats = .{ .at = 2 };
    const root = try p.shape(.{ .filter = &f });
    var buf: [4]Id = undefined;
    const ids = p.chainIds(root, &buf);
    try testing.expectEqual(@as(usize, 2), ids.len);
    try p.credit(ids[1], .{ .ns = 30, .rows = 8, .calls = 1 });
    try p.credit(ids[0], .{ .ns = 50, .rows = 3, .calls = 1 });
    try testing.expectEqual(@as(u64, 20), p.nodes.getPtr(ids[0]).?.exclusive(&p));
    try testing.expectEqual(@as(u64, 8), p.nodes.getPtr(ids[0]).?.rowsIn(&p));
}

test "profile: chains' facts add up, but one every chain shares is counted once" {
    var list: std.ArrayListUnmanaged(Fact) = .empty;
    defer list.deinit(testing.allocator);
    for (0..3) |_| {
        try addFact(testing.allocator, &list, .{ .name = "sorted runs spilled", .value = 2 });
        try addFact(testing.allocator, &list, .{ .name = "build rows", .value = 81, .fold = .max });
    }
    try testing.expectEqual(@as(u64, 6), list.items[0].value);
    try testing.expectEqual(@as(u64, 81), list.items[1].value);
}

test "profile: a stage's text is its SQL" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var k = [_][]const u8{"n"};
    const keys = [_]ast.SortKey{.{ .field = .{ .parts = &k }, .desc = true, .nulls_first = true }};
    try testing.expectEqualStrings("5 by n DESC", try topNText(a, .{ .keys = &keys }, .{ .count = 5 }));
    var g = [_][]const u8{"pais"};
    const by = [_]ast.QualName{.{ .parts = &g }};
    const aggs = [_]ast.AggItem{.{ .name = "n", .func = .count, .arg = null }};
    const st = ast.Stage{ .node = .{ .aggregate = .{ .aggs = &aggs, .by = &by } }, .pos = .{ .line = 1, .col = 1 } };
    try testing.expectEqualStrings("by pais; count(*)", try stageText(a, st));
}
