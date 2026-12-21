//! Landlock (Linux 5.13 and later), which `kernel --sandbox` confines itself with.
//! Once `confine` returns, no thread of the process opens a file or folder its rules
//! do not name, or makes, writes, renames or removes one outside a writable rule;
//! from ABI 6 none signals a process or reaches an abstract Unix socket outside the
//! process either; nothing the process starts lifts it. A rule names a file or a
//! folder, a folder standing for everything under it, and holds the inode it opened:
//! a file replaced by a rename is another file. Files opened before stay open. The
//! rights are basalt's that the running Linux knows (its Landlock ABI), so an older
//! one enforces fewer and refuses nothing. A confinement covers the thread that
//! takes it and the threads it starts after, so `main` parks the process's first
//! thread in `host` while the CLI runs on another, and confines it there too. Where
//! Landlock is missing or turned off, `confine` says why and confines nothing.

const std = @import("std");
const linux = std.os.linux;
const platform = @import("platform.zig");

pub const Rule = struct {
    path: []const u8,
    /// Files and folders may be made, written, renamed and removed under it.
    write: bool = false,
};

pub const Outcome = union(enum) {
    /// Confined, by the Landlock ABI version the running Linux has.
    confined: u32,
    /// Nothing confined: why Landlock cannot be used here.
    unavailable: []const u8,
    /// Nothing confined: a rule's path does not open.
    missing: struct { path: []const u8, err: linux.E },
    /// A Landlock call failed, past which nothing more was confined.
    failed: struct { call: []const u8, err: linux.E },
};

/// Landlock's file rights (`LANDLOCK_ACCESS_FS_*`), the ones basalt grants.
const fs = struct {
    const execute: u64 = 1 << 0;
    const write_file: u64 = 1 << 1;
    const read_file: u64 = 1 << 2;
    const read_dir: u64 = 1 << 3;
    const remove_dir: u64 = 1 << 4;
    const remove_file: u64 = 1 << 5;
    const make_dir: u64 = 1 << 7;
    const make_reg: u64 = 1 << 8;
    const refer: u64 = 1 << 13;
    const truncate: u64 = 1 << 14;
    const ioctl_dev: u64 = 1 << 15;
};

const read_rights = fs.read_file | fs.read_dir;
const write_rights = read_rights | fs.write_file | fs.remove_dir | fs.remove_file | fs.make_dir | fs.make_reg | fs.refer | fs.truncate;

/// The rights that apply to a file, not a folder, which a rule on a file holds alone.
const file_rights = fs.execute | fs.write_file | fs.read_file | fs.truncate | fs.ioctl_dev;

/// `LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL` (ABI 6).
const scope_all: u64 = 0b11;

const create_version: usize = 1 << 0;
const rule_path_beneath: usize = 1;

const RulesetAttr = extern struct { handled_access_fs: u64, handled_access_net: u64 = 0, scoped: u64 = 0 };

/// `struct landlock_path_beneath_attr`, packed in C: the kernel reads its first 12
/// bytes, which this layout matches.
const PathBeneath = extern struct { allowed_access: u64, parent_fd: i32 };

/// The file rights Landlock ABI `abi` knows: a confinement denies each where no rule
/// grants it.
fn handled(abi: u32) u64 {
    var m: u64 = (1 << 13) - 1;
    if (abi >= 2) m |= fs.refer;
    if (abi >= 3) m |= fs.truncate;
    if (abi >= 5) m |= fs.ioctl_dev;
    return m;
}

fn errnoOf(rc: usize) linux.E {
    const signed: isize = @bitCast(rc);
    return if (signed > -4096 and signed < 0) @enumFromInt(-signed) else .SUCCESS;
}

/// Confines the process to `rules`, every thread of it that `host` holds and the one
/// calling; see the file's header.
pub fn confine(rules: []const Rule) Outcome {
    if (comptime !platform.landlock) return .{ .unavailable = "Landlock is Linux's, and this system is not Linux" };
    const v = linux.syscall3(.landlock_create_ruleset, 0, 0, create_version);
    switch (errnoOf(v)) {
        .SUCCESS => {},
        .NOSYS => return .{ .unavailable = "this Linux has no Landlock, which 5.13 and later have" },
        .OPNOTSUPP => return .{ .unavailable = "Landlock is turned off in this Linux: the `lsm=` it booted with leaves it out" },
        else => return .{ .unavailable = "a seccomp filter (a container's, say) refuses Landlock's calls" },
    }
    const abi: u32 = @intCast(v);
    const attr = RulesetAttr{ .handled_access_fs = handled(abi), .scoped = if (abi >= 6) scope_all else 0 };
    const rc = linux.syscall3(.landlock_create_ruleset, @intFromPtr(&attr), @sizeOf(RulesetAttr), 0);
    if (errnoOf(rc) != .SUCCESS) return .{ .failed = .{ .call = "landlock_create_ruleset", .err = errnoOf(rc) } };
    const ruleset: i32 = @intCast(rc);
    defer _ = linux.close(ruleset);
    for (rules) |r| if (addRule(ruleset, r, attr.handled_access_fs)) |bad| return bad;
    if (restrictThread(ruleset)) |bad| return bad;
    if (host.confine(ruleset)) |bad| return bad;
    return .{ .confined = abi };
}

fn addRule(ruleset: i32, r: Rule, mask: u64) ?Outcome {
    var buf: [std.fs.max_path_bytes + 1]u8 = undefined;
    if (r.path.len >= buf.len or std.mem.indexOfScalar(u8, r.path, 0) != null) return .{ .missing = .{ .path = r.path, .err = .NAMETOOLONG } };
    @memcpy(buf[0..r.path.len], r.path);
    buf[r.path.len] = 0;
    const rc = linux.openat(linux.AT.FDCWD, @ptrCast(&buf), .{ .PATH = true, .CLOEXEC = true }, 0);
    if (errnoOf(rc) != .SUCCESS) return .{ .missing = .{ .path = r.path, .err = errnoOf(rc) } };
    const fd: i32 = @intCast(rc);
    defer _ = linux.close(fd);
    var st: linux.Stat = undefined;
    const sr = linux.fstat(fd, &st);
    if (errnoOf(sr) != .SUCCESS) return .{ .failed = .{ .call = "fstat", .err = errnoOf(sr) } };
    var allowed = (if (r.write) write_rights else read_rights) & mask;
    if (!linux.S.ISDIR(st.mode)) allowed &= file_rights;
    const pb = PathBeneath{ .allowed_access = allowed, .parent_fd = fd };
    const ar = linux.syscall4(.landlock_add_rule, @as(usize, @intCast(ruleset)), rule_path_beneath, @intFromPtr(&pb), 0);
    if (errnoOf(ar) != .SUCCESS) return .{ .failed = .{ .call = "landlock_add_rule", .err = errnoOf(ar) } };
    return null;
}

/// Confines the calling thread to `ruleset`, after setting its no_new_privs, which
/// Landlock asks of a process without CAP_SYS_ADMIN.
fn restrictThread(ruleset: i32) ?Outcome {
    const pr = linux.prctl(@intFromEnum(linux.PR.SET_NO_NEW_PRIVS), 1, 0, 0, 0);
    if (errnoOf(pr) != .SUCCESS) return .{ .failed = .{ .call = "prctl(PR_SET_NO_NEW_PRIVS)", .err = errnoOf(pr) } };
    const rr = linux.syscall2(.landlock_restrict_self, @as(usize, @intCast(ruleset)), 0);
    if (errnoOf(rr) != .SUCCESS) return .{ .failed = .{ .call = "landlock_restrict_self", .err = errnoOf(rr) } };
    return null;
}

/// The process's first thread while the CLI runs on another: `main` calls `begin`
/// before it starts the CLI's thread and `serve` after, which waits for `end` and in
/// the meantime takes on this thread the confinement the CLI takes on its own.
pub const host = struct {
    var mtx: std.Thread.Mutex = .{};
    var cv: std.Thread.Condition = .{};
    var hosting = false;
    var ruleset: i32 = -1;
    var answer: ?(?Outcome) = null;

    pub fn begin() void {
        mtx.lock();
        defer mtx.unlock();
        hosting = true;
    }

    pub fn serve() void {
        if (comptime !platform.landlock) return;
        mtx.lock();
        defer mtx.unlock();
        while (hosting) {
            if (ruleset >= 0 and answer == null) {
                answer = restrictThread(ruleset);
                cv.broadcast();
                continue;
            }
            cv.wait(&mtx);
        }
    }

    /// The CLI's thread is done, or never started and the first thread runs the CLI.
    pub fn end() void {
        mtx.lock();
        defer mtx.unlock();
        hosting = false;
        cv.broadcast();
    }

    fn confine(fd: i32) ?Outcome {
        mtx.lock();
        defer mtx.unlock();
        if (!hosting) return null;
        ruleset = fd;
        answer = null;
        cv.broadcast();
        while (answer == null) cv.wait(&mtx);
        ruleset = -1;
        return answer.?;
    }
};

test "a confined process reads under its rules, writes under a writable one, and nothing else" {
    if (comptime !platform.landlock) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makeDir("ro");
    try tmp.dir.makeDir("rw");
    try tmp.dir.makeDir("no");
    try tmp.dir.writeFile(.{ .sub_path = "ro/a", .data = "a" });
    try tmp.dir.writeFile(.{ .sub_path = "no/b", .data = "b" });
    try tmp.dir.writeFile(.{ .sub_path = "one", .data = "1" });
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &root_buf);
    var paths: [6][std.fs.max_path_bytes + 8]u8 = undefined;
    const ro = try std.fmt.bufPrintZ(&paths[0], "{s}/ro", .{root});
    const rw = try std.fmt.bufPrintZ(&paths[1], "{s}/rw", .{root});
    const one = try std.fmt.bufPrintZ(&paths[2], "{s}/one", .{root});
    const ro_a = try std.fmt.bufPrintZ(&paths[3], "{s}/ro/a", .{root});
    const no_b = try std.fmt.bufPrintZ(&paths[4], "{s}/no/b", .{root});
    const rw_c = try std.fmt.bufPrintZ(&paths[5], "{s}/rw/c", .{root});

    const pid = try std.posix.fork();
    if (pid == 0) {
        const Child = struct {
            fn opens(p: [*:0]const u8, flags: linux.O) linux.E {
                const rc = linux.openat(linux.AT.FDCWD, p, flags, 0o600);
                if (errnoOf(rc) == .SUCCESS) _ = linux.close(@intCast(rc));
                return errnoOf(rc);
            }
            fn run(r: []const Rule, ro_a_: [*:0]const u8, one_: [*:0]const u8, no_b_: [*:0]const u8, rw_c_: [*:0]const u8, ro_: [*:0]const u8) u8 {
                switch (confine(r)) {
                    .confined => {},
                    .unavailable => return 77,
                    else => return 1,
                }
                if (opens(ro_a_, .{}) != .SUCCESS) return 2;
                if (opens(one_, .{}) != .SUCCESS) return 3;
                if (opens(no_b_, .{}) != .ACCES) return 4;
                if (opens(rw_c_, .{ .ACCMODE = .WRONLY, .CREAT = true }) != .SUCCESS) return 5;
                if (opens(ro_, .{ .DIRECTORY = true }) != .SUCCESS) return 6;
                if (errnoOf(linux.mkdirat(linux.AT.FDCWD, ro_, 0o700)) == .SUCCESS) return 7;
                return 0;
            }
        };
        const rules = [_]Rule{ .{ .path = ro }, .{ .path = one }, .{ .path = rw, .write = true } };
        linux.exit_group(Child.run(&rules, ro_a, one, no_b, rw_c, ro));
    }
    const res = std.posix.waitpid(pid, 0);
    const code = std.posix.W.EXITSTATUS(res.status);
    if (code == 77) return error.SkipZigTest;
    try std.testing.expectEqual(@as(u8, 0), code);
    try tmp.dir.access("rw/c", .{});
}

test "a rule whose path does not open confines nothing and names the path" {
    if (comptime !platform.landlock) return error.SkipZigTest;
    const pid = try std.posix.fork();
    if (pid == 0) {
        const got = confine(&.{.{ .path = "/nonexistent/basalt-landlock" }});
        linux.exit_group(switch (got) {
            .missing => |m| if (m.err == .NOENT and std.mem.eql(u8, m.path, "/nonexistent/basalt-landlock")) 0 else 2,
            .unavailable => 77,
            else => 1,
        });
    }
    const res = std.posix.waitpid(pid, 0);
    const code = std.posix.W.EXITSTATUS(res.status);
    if (code == 77) return error.SkipZigTest;
    try std.testing.expectEqual(@as(u8, 0), code);
}
