//! The built-in scalar function table: each name with its typing rule, its row form
//! and, where one exists, its vector kernel. A function written once as math
//! (`fn_scalar.zig`) gets both forms from `scalar.zig`; the rest have a row form in
//! `fn_row.zig` and, a few, a hand-written kernel in `fn_vec.zig`.

const Batch = @import("../batch.zig").Batch;
const EvalError = @import("../eval.zig").EvalError;
const Type = @import("../../lang/types.zig").Type;
const TypeCtx = @import("../eval.zig").TypeCtx;
const TypeError = @import("../eval.zig").TypeError;
const Value = @import("../value.zig").Value;
const Vec = @import("vec.zig").Vec;
const VecError = @import("vec.zig").VecError;
const ast = @import("../../lang/ast.zig");
const fn_search = @import("fn_search.zig");
const per_row = @import("fn_row.zig").per_row;
const fn_list = @import("fn_list.zig");
const fn_similarity = @import("fn_similarity.zig");
const fn_chunks = @import("fn_chunks.zig");
const fn_split = @import("fn_split.zig");
const fn_extract_all = @import("fn_extract_all.zig");
const std = @import("std");
const typing = @import("fn_typing.zig").typing;
const vectorized = @import("fn_vec.zig").vectorized;
const f = @import("fn_scalar.zig");

fn S(comptime F: type) type {
    return @import("scalar.zig").Scalar(F);
}

/// An entry whose typing rule, row form and kernel all come from `F`'s declaration.
fn auto(comptime name: []const u8, comptime F: type) Builtin {
    return .{
        .name = name,
        .type_fn = @import("scalar.zig").typeRule(F),
        .eval_fn = S(F).eval,
        .vec_fn = if (@hasDecl(F, "vec")) F.vec else S(F).vec,
        .sig = name ++ F.signature,
        .io = @hasDecl(F, "io") and F.io,
    };
}

const r = @import("fn_records.zig");

/// The byte, charset, field-decoding and field-encoding functions (`fn_records.zig`).
const records = blk: {
    const ints = .{ .{ "u8", u8 }, .{ "i8", i8 }, .{ "u16", u16 }, .{ "i16", i16 }, .{ "u32", u32 }, .{ "i32", i32 }, .{ "u64", u64 }, .{ "i64", i64 } };
    const floats = .{ .{ "f32", f32 }, .{ "f64", f64 } };
    var out: []const Builtin = &.{
        auto("byte_len", r.ByteLen),           auto("byte_slice", r.ByteSlice),     auto("byte_at", r.ByteAt),
        auto("byte_find", r.ByteFind),         auto("hex", r.Hex),                  auto("unhex", r.Unhex),
        auto("decode", r.Decode),              auto("encode", r.Encode),            auto("text_at", r.TextAt),
        auto("int_at", r.IntAt),               auto("decimal_at", r.DecimalAt),     auto("date_at", r.DateAt),
        auto("time_at", r.TimeAt),             auto("timestamp_at", r.TimestampAt), auto("zoned_at", r.ZonedAt),
        auto("packed_at", r.PackedAt),         auto("fmt_text", r.FmtText),         auto("fmt_int", r.FmtInt),
        auto("fmt_decimal", r.FmtDecimal),     auto("fmt_date", r.FmtDate),         auto("fmt_time", r.FmtTime),
        auto("fmt_timestamp", r.FmtTimestamp), auto("fmt_zoned", r.FmtZoned),       auto("fmt_packed", r.FmtPacked),
        auto("read_bytes", r.ReadBytes),       auto("file_size", r.FileSize),
    };
    for (ints) |it| {
        const one = @sizeOf(it[1]) == 1;
        for (if (one) .{.little} else .{ .little, .big }) |e| {
            const suffix = if (one) "" else if (e == .little) "le" else "be";
            out = out ++ .{ auto(it[0] ++ suffix ++ "_at", r.BinIntAt(it[1], e)), auto("fmt_" ++ it[0] ++ suffix, r.FmtBinInt(it[1], e)) };
        }
    }
    for (floats) |ft| for (.{ .little, .big }) |e| {
        const suffix = if (e == .little) "le" else "be";
        out = out ++ .{ auto(ft[0] ++ suffix ++ "_at", r.BinFloatAt(ft[1], e)), auto("fmt_" ++ ft[0] ++ suffix, r.FmtBinFloat(ft[1], e)) };
    };
    break :blk out;
};

const m = @import("fn_math.zig");

/// The elementary math functions (`fn_math.zig`).
const math = [_]Builtin{
    auto("exp", m.Exp),           auto("ln", m.Ln),             auto("log10", m.Log10),             auto("log2", m.Log2),
    auto("log", m.Log),           auto("cbrt", m.Cbrt),         auto("pi", m.Pi),                   auto("sin", m.Sin),
    auto("cos", m.Cos),           auto("tan", m.Tan),           auto("cot", m.Cot),                 auto("asin", m.Asin),
    auto("acos", m.Acos),         auto("atan", m.Atan),         auto("atan2", m.Atan2),             auto("degrees", m.Degrees),
    auto("radians", m.Radians),   auto("gcd", m.Gcd),           auto("lcm", m.Lcm),                 auto("factorial", m.Factorial),
    auto("isnan", m.Class(.nan)), auto("isinf", m.Class(.inf)), auto("isfinite", m.Class(.finite)), .{ .name = "width_bucket", .type_fn = m.WidthBucket.typing, .eval_fn = m.WidthBucket.eval, .vec_fn = m.WidthBucket.vec, .sig = "width_bucket" ++ m.WidthBucket.signature },
};

const z = @import("fn_fuzzy.zig");

/// The text similarity functions (`fn_fuzzy.zig`).
const fuzzy = [_]Builtin{
    auto("levenshtein", z.Levenshtein),    auto("damerau_levenshtein", z.DamerauLevenshtein),
    auto("jaro_similarity", z.Jaro),       auto("jaro_winkler_similarity", z.JaroWinkler),
    auto("trigram_similarity", z.Trigram), auto("soundex", z.Soundex),
};

pub const max_str_bytes = 1 << 20;

/// `mod(a, b)` is `a % b`, in both forms.
const Mod = struct {
    fn node(c: ast.Expr.Call) ast.Expr {
        return .{ .binary = .{ .op = .mod, .l = c.args[0], .r = c.args[1] } };
    }

    fn eval(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch, row: usize) EvalError!Value {
        var e = node(c);
        return @import("row.zig").evalRow(arena, &e, batch, row);
    }

    fn vec(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        var e = node(c);
        return @import("vec.zig").evalVecNode(arena, &e, batch);
    }
};

pub const Builtin = struct {
    name: []const u8,
    type_fn: *const fn (*TypeCtx, ast.Expr.Call) TypeError!Type,
    eval_fn: *const fn (std.mem.Allocator, ast.Expr.Call, Batch, usize) EvalError!Value,
    vec_fn: ?*const fn (std.mem.Allocator, ast.Expr.Call, Batch) VecError!Vec = null,
    sig: ?[]const u8 = null,
    io: bool = false,
};

pub const builtins = base ++ records[0..records.len].* ++ math ++ fuzzy;

const base = [_]Builtin{
    .{ .name = "now", .type_fn = typing.now, .eval_fn = per_row.now, .vec_fn = vectorized.now },
    .{ .name = "today", .type_fn = typing.today, .eval_fn = per_row.today, .vec_fn = vectorized.today },
    .{ .name = "random", .type_fn = typing.random, .eval_fn = per_row.random, .vec_fn = vectorized.random },
    .{ .name = "regexp_replace", .type_fn = typing.regexpReplace, .eval_fn = per_row.regexpReplace, .vec_fn = S(f.RegexpReplace).vec },
    .{ .name = "regexp_matches", .type_fn = typing.regexpMatches, .eval_fn = S(f.RegexpMatches).eval, .vec_fn = S(f.RegexpMatches).vec },
    .{ .name = "regexp_extract", .type_fn = typing.regexpExtract, .eval_fn = S(f.RegexpExtract).eval, .vec_fn = S(f.RegexpExtract).vec },
    .{ .name = "regexp_extract_all", .type_fn = fn_extract_all.typing, .eval_fn = fn_extract_all.rowFn, .vec_fn = fn_extract_all.vecFn },
    .{ .name = "md5", .type_fn = typing.digest, .eval_fn = S(f.Digest(std.crypto.hash.Md5)).eval, .vec_fn = S(f.Digest(std.crypto.hash.Md5)).vec },
    .{ .name = "sha256", .type_fn = typing.digest, .eval_fn = S(f.Digest(std.crypto.hash.sha2.Sha256)).eval, .vec_fn = S(f.Digest(std.crypto.hash.sha2.Sha256)).vec },
    .{ .name = "xxhash64", .type_fn = typing.digest, .eval_fn = S(f.XxHash64).eval, .vec_fn = S(f.XxHash64).vec },
    .{ .name = "concat_ws", .type_fn = typing.concatWs, .eval_fn = S(f.ConcatWs).eval, .vec_fn = S(f.ConcatWs).vec },
    .{ .name = "date_trunc", .type_fn = typing.dateTruncExtract, .eval_fn = S(f.DateTrunc).eval, .vec_fn = S(f.DateTrunc).vec },
    .{ .name = "extract", .type_fn = typing.dateTruncExtract, .eval_fn = S(f.Extract).eval, .vec_fn = vectorized.extract },
    .{ .name = "upper", .type_fn = typing.unaryString, .eval_fn = S(f.CaseMap(true)).eval, .vec_fn = S(f.CaseMap(true)).vec },
    .{ .name = "lower", .type_fn = typing.unaryString, .eval_fn = S(f.CaseMap(false)).eval, .vec_fn = S(f.CaseMap(false)).vec },
    .{ .name = "length", .type_fn = typing.strlen, .eval_fn = S(f.Length(true)).eval, .vec_fn = S(f.Length(true)).vec },
    .{ .name = "strlen", .type_fn = typing.strlen, .eval_fn = S(f.Length(false)).eval, .vec_fn = S(f.Length(false)).vec },
    .{ .name = "bit_count", .type_fn = typing.bitCountToHex, .eval_fn = S(f.BitCount).eval, .vec_fn = S(f.BitCount).vec },
    .{ .name = "to_hex", .type_fn = typing.bitCountToHex, .eval_fn = S(f.ToHex).eval, .vec_fn = S(f.ToHex).vec },
    .{ .name = "from_hex", .type_fn = typing.fromHex, .eval_fn = S(f.FromHex).eval, .vec_fn = S(f.FromHex).vec },
    .{ .name = "concat", .type_fn = typing.concat, .eval_fn = S(f.Concat).eval, .vec_fn = S(f.Concat).vec },
    .{ .name = "coalesce", .type_fn = typing.coalesce, .eval_fn = per_row.coalesce, .vec_fn = vectorized.coalesce },
    .{ .name = "cardinality", .type_fn = typing.cardinality, .eval_fn = per_row.cardinality, .vec_fn = vectorized.cardinality },
    .{ .name = "__agg_args", .type_fn = typing.aggArgs, .eval_fn = per_row.aggArgs, .vec_fn = vectorized.aggArgs },
    .{ .name = "__change_need", .type_fn = typing.changeNeed, .eval_fn = per_row.changeNeed },
    .{ .name = "__change_last", .type_fn = typing.changeLast, .eval_fn = per_row.changeLast },
    .{ .name = "__percentile", .type_fn = typing.percentile, .eval_fn = per_row.percentile, .vec_fn = vectorized.percentile },
    .{ .name = "starts_with", .type_fn = typing.strPredicate, .eval_fn = S(f.Match(.starts_with)).eval, .vec_fn = S(f.Match(.starts_with)).vec },
    .{ .name = "ends_with", .type_fn = typing.strPredicate, .eval_fn = S(f.Match(.ends_with)).eval, .vec_fn = S(f.Match(.ends_with)).vec },
    .{ .name = "contains", .type_fn = typing.strPredicate, .eval_fn = S(f.Match(.contains)).eval, .vec_fn = S(f.Match(.contains)).vec },
    .{ .name = "search", .type_fn = fn_search.typeSearch, .eval_fn = fn_search.rowSearch, .vec_fn = fn_search.vecSearch },
    .{ .name = "like", .type_fn = typing.strPredicate, .eval_fn = S(f.Match(.like)).eval, .vec_fn = vectorized.like },
    .{ .name = "ilike", .type_fn = typing.strPredicate, .eval_fn = S(f.Match(.ilike)).eval, .vec_fn = vectorized.ilike },
    auto("trim", f.Trim(.both)),
    auto("ltrim", f.Trim(.left)),
    auto("rtrim", f.Trim(.right)),
    .{ .name = "substr", .type_fn = typing.substr, .eval_fn = S(f.Substr).eval, .vec_fn = S(f.Substr).vec },
    .{ .name = "replace", .type_fn = typing.replace, .eval_fn = S(f.Replace).eval, .vec_fn = S(f.Replace).vec },
    .{ .name = "abs", .type_fn = typing.abs, .eval_fn = f.Abs.eval, .vec_fn = f.Abs.vec },
    .{ .name = "floor", .type_fn = typing.floorCeil, .eval_fn = f.Whole(true).eval, .vec_fn = f.Whole(true).vec },
    .{ .name = "ceil", .type_fn = typing.floorCeil, .eval_fn = f.Whole(false).eval, .vec_fn = f.Whole(false).vec },
    .{ .name = "round", .type_fn = typing.round, .eval_fn = f.Round.eval, .vec_fn = f.Round.vec },
    .{ .name = "trunc", .type_fn = typing.round, .eval_fn = f.Trunc.eval, .vec_fn = f.Trunc.vec },
    .{ .name = "mod", .type_fn = typing.mod, .eval_fn = Mod.eval, .vec_fn = Mod.vec },
    .{ .name = "power", .type_fn = typing.power, .eval_fn = S(f.Power).eval, .vec_fn = S(f.Power).vec },
    .{ .name = "sqrt", .type_fn = typing.sqrt, .eval_fn = S(f.Sqrt).eval, .vec_fn = S(f.Sqrt).vec },
    .{ .name = "sign", .type_fn = typing.sign, .eval_fn = f.Sign.eval, .vec_fn = f.Sign.vec },
    .{ .name = "nullif", .type_fn = typing.nullif, .eval_fn = per_row.nullif, .vec_fn = vectorized.nullif },
    .{ .name = "greatest", .type_fn = typing.greatestLeast, .eval_fn = per_row.greatestLeast, .vec_fn = vectorized.Extreme(true).vec },
    .{ .name = "least", .type_fn = typing.greatestLeast, .eval_fn = per_row.greatestLeast, .vec_fn = vectorized.Extreme(false).vec },
    .{ .name = "lpad", .type_fn = typing.pad, .eval_fn = S(f.Pad(true)).eval, .vec_fn = S(f.Pad(true)).vec },
    .{ .name = "rpad", .type_fn = typing.pad, .eval_fn = S(f.Pad(false)).eval, .vec_fn = S(f.Pad(false)).vec },
    .{ .name = "left", .type_fn = typing.leftRight, .eval_fn = S(f.End(true)).eval, .vec_fn = S(f.End(true)).vec },
    .{ .name = "right", .type_fn = typing.leftRight, .eval_fn = S(f.End(false)).eval, .vec_fn = S(f.End(false)).vec },
    .{ .name = "split_part", .type_fn = typing.splitPart, .eval_fn = S(f.SplitPart).eval, .vec_fn = S(f.SplitPart).vec },
    .{ .name = "strpos", .type_fn = typing.strpos, .eval_fn = S(f.Strpos).eval, .vec_fn = S(f.Strpos).vec },
    .{ .name = "repeat", .type_fn = typing.repeat, .eval_fn = S(f.Repeat).eval, .vec_fn = S(f.Repeat).vec },
    .{ .name = "reverse", .type_fn = typing.reverse, .eval_fn = S(f.Reverse).eval, .vec_fn = S(f.Reverse).vec },
    .{ .name = "date_add", .type_fn = typing.dateAdd, .eval_fn = f.DateAdd.eval, .vec_fn = f.DateAdd.vec },
    .{ .name = "date_diff", .type_fn = typing.dateDiff, .eval_fn = S(f.DateDiff).eval, .vec_fn = S(f.DateDiff).vec },
    .{ .name = "make_date", .type_fn = typing.makeDate, .eval_fn = S(f.MakeDate).eval, .vec_fn = S(f.MakeDate).vec },
    .{ .name = "last_day", .type_fn = typing.lastDay, .eval_fn = f.LastDay.eval, .vec_fn = f.LastDay.vec },
    .{ .name = "epoch", .type_fn = typing.epoch, .eval_fn = S(f.Epoch).eval, .vec_fn = S(f.Epoch).vec },
    .{ .name = "epoch_ms", .type_fn = typing.epoch, .eval_fn = S(f.EpochMs).eval, .vec_fn = S(f.EpochMs).vec },
    .{ .name = "epoch_us", .type_fn = typing.epoch, .eval_fn = S(f.EpochUs).eval, .vec_fn = S(f.EpochUs).vec },
    .{ .name = "to_timestamp", .type_fn = typing.toTimestamp, .eval_fn = f.ToTimestamp.eval, .vec_fn = f.ToTimestamp.vec },
    auto("from_utc_timestamp", f.FromUtc),
    auto("to_utc_timestamp", f.ToUtc),
    .{ .name = "strftime", .type_fn = typing.strftime, .eval_fn = S(f.Strftime).eval, .vec_fn = vectorized.strftime },
    .{ .name = "strptime", .type_fn = typing.strptime, .eval_fn = S(f.Strptime(false)).eval, .vec_fn = S(f.Strptime(false)).vec },
    .{ .name = "try_strptime", .type_fn = typing.strptime, .eval_fn = S(f.Strptime(true)).eval, .vec_fn = S(f.Strptime(true)).vec },
    .{ .name = "unaccent", .type_fn = typing.unaryString, .eval_fn = S(f.Unaccent).eval, .vec_fn = S(f.Unaccent).vec },
    .{ .name = "strip_accents", .type_fn = typing.unaryString, .eval_fn = S(f.Unaccent).eval, .vec_fn = S(f.Unaccent).vec },
    .{ .name = "translate", .type_fn = typing.translate, .eval_fn = S(f.Translate).eval, .vec_fn = S(f.Translate).vec },
    .{ .name = "initcap", .type_fn = typing.unaryString, .eval_fn = S(f.Initcap).eval, .vec_fn = S(f.Initcap).vec },
    .{ .name = "ascii", .type_fn = typing.strlen, .eval_fn = S(f.Ascii).eval, .vec_fn = S(f.Ascii).vec },
    .{ .name = "chr", .type_fn = typing.chr, .eval_fn = S(f.Chr).eval, .vec_fn = S(f.Chr).vec },
    .{ .name = "json_get", .type_fn = typing.jsonGet, .eval_fn = S(f.JsonGet).eval, .vec_fn = S(f.JsonGet).vec },
    .{ .name = "json_filter", .type_fn = typing.jsonLambda, .eval_fn = per_row.jsonLambda },
    .{ .name = "list_filter", .type_fn = fn_list.typing, .eval_fn = fn_list.rowFn, .vec_fn = fn_list.vecFn },
    .{ .name = "list_transform", .type_fn = fn_list.typing, .eval_fn = fn_list.rowFn, .vec_fn = fn_list.vecFn },
    .{ .name = "list_any", .type_fn = fn_list.typing, .eval_fn = fn_list.rowFn, .vec_fn = fn_list.vecFn },
    .{ .name = "list_all", .type_fn = fn_list.typing, .eval_fn = fn_list.rowFn, .vec_fn = fn_list.vecFn },
    .{ .name = "list_reduce", .type_fn = fn_list.typing, .eval_fn = fn_list.rowFn, .vec_fn = fn_list.vecFn },
    .{ .name = "text_chunks", .type_fn = fn_chunks.typing, .eval_fn = fn_chunks.rowFn, .vec_fn = fn_chunks.vecFn },
    .{ .name = "string_split", .type_fn = fn_split.typing, .eval_fn = fn_split.rowFn, .vec_fn = fn_split.vecFn },
    .{ .name = "list_cosine_similarity", .type_fn = fn_similarity.typing, .eval_fn = fn_similarity.rowFn, .vec_fn = fn_similarity.vecFn },
    .{ .name = "list_cosine_distance", .type_fn = fn_similarity.typing, .eval_fn = fn_similarity.rowFn, .vec_fn = fn_similarity.vecFn },
    .{ .name = "list_distance", .type_fn = fn_similarity.typing, .eval_fn = fn_similarity.rowFn, .vec_fn = fn_similarity.vecFn },
    .{ .name = "list_inner_product", .type_fn = fn_similarity.typing, .eval_fn = fn_similarity.rowFn, .vec_fn = fn_similarity.vecFn },
    .{ .name = "list_negative_inner_product", .type_fn = fn_similarity.typing, .eval_fn = fn_similarity.rowFn, .vec_fn = fn_similarity.vecFn },
    .{ .name = "json_transform", .type_fn = typing.jsonLambda, .eval_fn = per_row.jsonLambda },
    .{ .name = "json_any", .type_fn = typing.jsonLambda, .eval_fn = per_row.jsonLambda },
    .{ .name = "json_all", .type_fn = typing.jsonLambda, .eval_fn = per_row.jsonLambda },
    .{ .name = "json_reduce", .type_fn = typing.jsonReduce, .eval_fn = per_row.jsonReduce },
    .{ .name = "chars", .type_fn = typing.chars, .eval_fn = S(f.Chars).eval, .vec_fn = S(f.Chars).vec },
    .{ .name = "json_range", .type_fn = typing.jsonRange, .eval_fn = per_row.jsonRange },
    .{ .name = "json_length", .type_fn = typing.jsonLength, .eval_fn = S(f.JsonLength).eval, .vec_fn = S(f.JsonLength).vec },
    .{ .name = "json_slice", .type_fn = typing.jsonSlice, .eval_fn = per_row.jsonSlice },
    .{ .name = "json_concat", .type_fn = typing.jsonConcat, .eval_fn = per_row.jsonConcat },
    .{ .name = "json_object", .type_fn = typing.jsonBuild, .eval_fn = per_row.jsonObject },
    .{ .name = "json_array", .type_fn = typing.jsonBuild, .eval_fn = per_row.jsonArray },
    .{ .name = "to_base64", .type_fn = typing.unaryString, .eval_fn = S(f.ToBase64).eval, .vec_fn = S(f.ToBase64).vec },
    .{ .name = "from_base64", .type_fn = typing.fromBase64, .eval_fn = S(f.FromBase64).eval, .vec_fn = S(f.FromBase64).vec },
    .{ .name = "url_encode", .type_fn = typing.unaryString, .eval_fn = S(f.UrlCode(true)).eval, .vec_fn = S(f.UrlCode(true)).vec },
    .{ .name = "url_decode", .type_fn = typing.unaryString, .eval_fn = S(f.UrlCode(false)).eval, .vec_fn = S(f.UrlCode(false)).vec },
};

pub fn lookupBuiltin(name: []const u8) ?*const Builtin {
    const map = comptime blk: {
        var kvs: [builtins.len]struct { []const u8, usize } = undefined;
        for (builtins, 0..) |b, i| kvs[i] = .{ b.name, i };
        break :blk std.StaticStringMap(usize).initComptime(kvs);
    };
    const i = map.get(name) orelse return null;
    return &builtins[i];
}

const testing_util = @import("testing_util.zig");
const column = @import("../column.zig");
const types = @import("../../lang/types.zig");
const Decimal = @import("../value.zig").Decimal;
const civil = @import("../../base/civil.zig");

fn testBatch(a: std.mem.Allocator) !Batch {
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const fs = [_]?f64{ 2.5, -2.5, null, nan, -0.0, inf, -inf, 0.125, 1234.5678 };
    const ds = [_]?Decimal{ .{ .unscaled = 125, .scale = 2 }, .{ .unscaled = -15, .scale = 1 }, null, .{ .unscaled = 3, .scale = 0 }, .{ .unscaled = -5, .scale = 2 }, .{ .unscaled = 255, .scale = 2 }, .{ .unscaled = 5, .scale = 1 }, .{ .unscaled = -1235, .scale = 2 }, .{ .unscaled = 99999, .scale = 2 } };
    const ss = [_]?[]const u8{ "pear", null, "apple", "", "fig", "b", "zz", "b", "kiwi" };
    const dts = [_]?i32{ 18000, -1, null, 0, 19357, civil.epoch.ce1, 11016, 18321, 2932896 };
    const ts = [_]?i64{ 1_600_000_123_456_789, -1, null, 0, 1_672_531_199_999_999, -62_135_596_800_000_000, 951_782_400_000_000, 1_000_000_000_000_000, 253_402_300_799_999_999 };
    const us = [_]?[]const u8{ "2024-02-29", "2023-02-29", null, "1999-12-31", "abc", "", "2000-01-01", "20-1-1", "2024-13-01" };
    const tms = [_]?i64{ 37_800_000_000, 0, null, 86_399_999_999, 45_296_789_012, 1, 3_600_000_000, 59_999_999, 43_200_000_000 };
    var fb = column.Builder.init(a, Type.init(.float).asNullable());
    var db = column.Builder.init(a, Type.decimal(10, 2).asNullable());
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    var dtb = column.Builder.init(a, Type.init(.date).asNullable());
    var tb = column.Builder.init(a, Type.init(.timestamp).asNullable());
    var ub = column.Builder.init(a, Type.init(.string).asNullable());
    var tmb = column.Builder.init(a, Type.init(.time).asNullable());
    for (fs, ds, ss, dts, ts, us, tms) |x, d, s, dt, t, u, tm| {
        try tmb.append(if (tm) |v| .{ .time = v } else .null);
        try dtb.append(if (dt) |v| .{ .date = v } else .null);
        try tb.append(if (t) |v| .{ .timestamp = v } else .null);
        try ub.append(if (u) |v| .{ .string = v } else .null);
        try fb.append(if (x) |v| .{ .float = v } else .null);
        try db.append(if (d) |v| .{ .decimal = v } else .null);
        try sb.append(if (s) |v| .{ .string = v } else .null);
    }
    const schema = try a.create(types.Schema);
    schema.* = .{ .fields = try a.dupe(types.Schema.Field, &.{
        .{ .name = "i", .ty = Type.init(.int).asNullable() },
        .{ .name = "z", .ty = Type.init(.int).asNullable() },
        .{ .name = "g", .ty = Type.init(.int).asNullable() },
        .{ .name = "m", .ty = Type.init(.int) },
        .{ .name = "f", .ty = Type.init(.float).asNullable() },
        .{ .name = "d", .ty = Type.decimal(10, 2).asNullable() },
        .{ .name = "s", .ty = Type.init(.string).asNullable() },
        .{ .name = "dt", .ty = Type.init(.date).asNullable() },
        .{ .name = "t", .ty = Type.init(.timestamp).asNullable() },
        .{ .name = "u", .ty = Type.init(.string).asNullable() },
        .{ .name = "tm", .ty = Type.init(.time).asNullable() },
    }) };
    const cols = try a.alloc(column.Column, 11);
    cols[0] = try column.intColumn(a, &.{ 5, -7, null, 0, 3, -2, 1000, 3, -45 });
    cols[1] = try column.intColumn(a, &.{ 0, 3, 1, null, 3, -2, 2, 0, 7 });
    cols[2] = try column.intColumn(a, &.{ 1, null, 0, -1, 2, 3, 1, 0, -2 });
    cols[3] = try column.intColumn(a, &.{ std.math.minInt(i64), 1, 2, 3, 4, 5, 6, 7, 8 });
    cols[4] = try fb.finish();
    cols[5] = try db.finish();
    cols[6] = try sb.finish();
    cols[7] = try dtb.finish();
    cols[8] = try tb.finish();
    cols[9] = try ub.finish();
    cols[10] = try tmb.finish();
    return .{ .schema = schema, .columns = cols, .len = fs.len };
}

test "numeric builtins: the kernels give the row forms' values, nulls, scales and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "abs(i)",            "abs(f)",           "abs(d)",          "abs(-3)",           "abs(-1.50)",
        "floor(i)",          "floor(f)",         "floor(d)",        "ceil(f)",           "ceil(d)",
        "round(i)",          "round(i, 1)",      "round(f)",        "round(f, 1)",       "round(f, -1)",
        "round(f, g)",       "round(d)",         "round(d, 1)",     "round(d, -1)",      "round(d, g)",
        "round(d, 5)",       "round(i, g)",      "sign(i)",         "sign(f)",           "sign(d)",
        "mod(i, 3)",         "mod(f, 2e0)",      "mod(d, 3)",       "mod(d, 0.4)",       "nullif(i, 3)",
        "nullif(i, z)",      "nullif(f, f)",     "nullif(d, 1.25)", "nullif(s, 'b')",    "greatest(i, z)",
        "least(i, z, 2)",    "greatest(f, 0e0)", "least(f, -1e0)",  "greatest(d, 1.5)",  "least(i, null, z)",
        "greatest(s, 'b')",  "least(s, s)",      "greatest(d, d)",  "least(z, i, g)",    "greatest(null, i)",
        "greatest(d, 0.50)", "least(0.50, d)",   "nullif(d, 0.50)", "greatest(0.50, d)", "least(d, 0.50, 0.5)",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "abs(m)",                               "mod(i, z)",                 "round(i, 1 / z)",           "nullif(i, 1.0)",
        "greatest(i, f)",                       "greatest(i, d)",            "nullif(f, i)",              "round(d, 40)",
        "if(z = 0, 0, mod(i, z))",              "if(m > 0, round(d, m), d)", "if(m > 0, round(f, m), f)", "if(m > 0, date_add('month', m, dt), dt)",
        "if(m > 0, date_add('year', m, t), t)",
    }, false);
}

test "width_bucket: PostgreSQL's buckets, numeric's exact where a DECIMAL meets no FLOAT and float8's otherwise, INTs alone included, and its errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, i64 }{
        .{ "width_bucket(5.35, 0.024, 10.06, 5)", 3 },
        .{ "width_bucket(0.3, 0.1, 0.5, 2)", 2 },
        .{ "width_bucket(1, 0, 49, 49)", 1 },
        .{ "width_bucket(1, 0.0, 49, 49)", 2 },
        .{ "width_bucket(1.0, 0, 49e0, 49)", 1 },
        .{ "width_bucket(0.3e0, 0.1, 0.5, 2)", 1 },
        .{ "width_bucket(-1, 0, 10, 5)", 0 },
        .{ "width_bucket(10, 0, 10, 5)", 6 },
        .{ "width_bucket(9.999, 0, 10, 5)", 5 },
        .{ "width_bucket(5, 10, 0, 5)", 3 },
        .{ "width_bucket(10, 10, 0, 5)", 1 },
        .{ "width_bucket(0, 10, 0, 5)", 6 },
        .{ "width_bucket(11, 10, 0, 5)", 0 },
        .{ "width_bucket(CAST('inf' AS FLOAT), 0, 1, 3)", 4 },
        .{ "width_bucket(1e308, -1e308, 1.5e308, 4)", 4 },
        .{ "width_bucket(CAST(9223372036854775806 AS DECIMAL(19, 0)), -9223372036854775807, 9223372036854775807, 9223372036854775807)", 9223372036854775807 },
        .{ "width_bucket(0.00000000000000000000000000000000000001, 0, 0.00000000000000000000000000000000000003, 3)", 2 },
    }) |c| {
        errdefer std.debug.print("`{s}`\n", .{c[0]});
        try std.testing.expectEqual(c[1], (try testing_util.evalLit(a, c[0])).int);
    }
    try std.testing.expect((try testing_util.evalLit(a, "width_bucket(NULL, 0, 1, 0)")) == .null);
    for ([_]struct { []const u8, []const u8 }{
        .{ "width_bucket(1, 0, 10, 1 - 1)", "width_bucket: count must be greater than zero, got 0" },
        .{ "width_bucket(1, 5, 5.0, 3)", "width_bucket: the lower bound cannot equal the upper bound" },
        .{ "width_bucket(1e0, 5, 5, 3)", "width_bucket: the lower bound cannot equal the upper bound" },
        .{ "width_bucket(CAST('nan' AS FLOAT), 0, 1, 3)", "width_bucket: the operand and the bounds cannot be NaN" },
        .{ "width_bucket(1, 0, CAST('inf' AS FLOAT), 3)", "width_bucket: the lower and upper bounds must be finite" },
    }) |c| {
        errdefer std.debug.print("`{s}`\n", .{c[0]});
        try std.testing.expectError(error.CastFailed, testing_util.evalLit(a, c[0]));
        try std.testing.expectEqualStrings(c[1], @import("../eval.zig").takeFailure(error.CastFailed).?);
    }
    try std.testing.expectError(error.IntOverflow, testing_util.evalLit(a, "width_bucket(5, 0, 1, 9223372036854775807)"));
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "width_bucket(i, -10, 10, 4)", "width_bucket(d, 0, 10, 5)",                 "width_bucket(d, 10.0, -1.5, 3)",
        "width_bucket(i, 0, 1000, 7)", "width_bucket(1000 - i, 0, 1000, 7)",        "width_bucket(if(isnan(f), 0e0, f), -10e0, 10e0, 3)",
        "width_bucket(i, d, 1000, 2)", "width_bucket(i, if(z > 0, z, 1), 1000, 9)",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "width_bucket(f, 0e0, 1e0, 2)", "width_bucket(i, 0, 10, z)", "width_bucket(i, z, z, 2)", "width_bucket(d, -1, 1e0, 6)",
    }, false);
}

test "temporal builtins: the kernels give the row forms' values, nulls and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "date_trunc('year', t)",                                "date_trunc('month', t)",                        "date_trunc('week', t)",
        "date_trunc('day', t)",                                 "date_trunc('hour', t)",                         "date_trunc('minute', t)",
        "date_trunc('second', t)",                              "date_trunc('MONTH', dt)",                       "date_trunc('week', dt)",
        "extract('year', t)",                                   "extract('month', dt)",                          "extract('week', t)",
        "extract('week', dt)",                                  "extract('day', t)",                             "extract('hour', t)",
        "extract('minute', t)",                                 "extract('second', t)",                          "extract('second', dt)",
        "date_add('day', i, dt)",                               "date_add('month', g, dt)",                      "date_add('year', z, t)",
        "date_add('hour', i, t)",                               "date_add('week', g, dt)",                       "date_add('second', i, t)",
        "date_add('month', 1, t)",                              "date_diff('day', t, dt)",                       "date_diff('month', dt, t)",
        "date_diff('week', t, t)",                              "date_diff('year', dt, date_add('day', i, dt))", "date_diff('hour', t, date_add('minute', i, t))",
        "make_date(2000 + i, 1 + mod(abs(z), 12), 1 + abs(g))", "epoch(t)",                                      "epoch(dt)",
        "to_timestamp(i)",                                      "to_timestamp(d)",                               "to_timestamp(if(f < 1e6 and f > -1e6, f, 0e0))",
        "to_timestamp(1.2345675)",                              "strftime(t, '%Y-%m-%d %H:%M:%S')",              "strftime(dt, '%y/%m/%d %%')",
        "strftime(t, s)",                                       "try_strptime(u, '%Y-%m-%d')",                   "try_strptime(s, u)",
        "strptime('2020-02-02', '%Y-%m-%d')",                   "greatest(dt, date_add('day', 3, dt))",          "least(t, date_trunc('day', t))",
        "dt - dt",                                              "dt - CAST('2000-01-01' AS DATE)",               "CAST('2000-01-01' AS DATE) - dt",
        "extract('dow', t)",                                    "extract('isodow', dt)",                         "extract('doy', t)",
        "extract('quarter', dt)",                               "extract('isoyear', t)",                         "extract('isoyear', dt)",
        "strftime(t, '%a %A %b %B %w %u %j %V %G %e %I %p')",   "strftime(dt, '%G-W%V-%u')",                     "last_day(dt)",
        "last_day(t)",                                          "last_day(if(m > 0, dt, null))",                 "from_utc_timestamp(t, '-03:00')",
        "to_utc_timestamp(t, '+05:30')",                        "from_utc_timestamp(dt, 'UTC')",                 "to_utc_timestamp(from_utc_timestamp(t, '-03:00'), '-03:00')",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "strptime(u, '%Y-%m-%d')",                                    "make_date(i, z, g)",                                        "make_date(nullif(z, 0), 1 / z, 1)",
        "date_add('day', 1 / z, dt)",                                 "date_add('day', nullif(z, 0), date_add('day', 1 / z, dt))", "to_timestamp(f)",
        "date_diff('day', nullif(t, t), date_add('day', 1 / z, dt))", "date_add('year', m, dt)",                                   "date_add('second', m, t)",
        "strftime(t, concat('%', s))",                                "date_add('month', i * 100000000, dt)",                      "from_utc_timestamp(t, s)",
    }, false);
}

test "random: a new FLOAT in [0, 1) a row, in the kernel and the row form alike, never one value for the batch" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    var diag: @import("../../lang/sql_parser.zig").Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try @import("../../lang/sql_parser.zig").parseExprStr(a, "random()", &diag);
    const v = try @import("vec.zig").evalVecNode(a, e, batch);
    try std.testing.expectEqual(batch.len, v.col.len);
    try std.testing.expect(v.col.ty.kind == .float and !v.col.ty.nullable);
    var seen = std.AutoHashMap(u64, void).init(a);
    for (v.col.data.f64[0..batch.len]) |x| {
        try std.testing.expect(x >= 0 and x < 1);
        try seen.put(@bitCast(x), {});
    }
    for (0..batch.len) |i| {
        const x = (try @import("row.zig").evalRow(a, e, batch, i)).float;
        try std.testing.expect(x >= 0 and x < 1);
        try seen.put(@bitCast(x), {});
    }
    try std.testing.expectEqual(2 * batch.len, seen.count());
}

test "last_day: the month's last day of a date or a timestamp, leap Februaries, and a date past what a timestamp holds" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, i64, u32, u32 }{
        .{ "last_day(DATE '2024-02-10')", 2024, 2, 29 },
        .{ "last_day(DATE '2023-02-28')", 2023, 2, 28 },
        .{ "last_day(DATE '1900-02-01')", 1900, 2, 28 },
        .{ "last_day(DATE '2000-02-01')", 2000, 2, 29 },
        .{ "last_day(TIMESTAMP '2026-12-31 23:59:59.999999')", 2026, 12, 31 },
        .{ "last_day(TIMESTAMP '1969-04-01 00:00:00')", 1969, 4, 30 },
        .{ "last_day(make_date(1000000, 11, 2))", 1000000, 11, 30 },
        .{ "last_day(make_date(-44, 3, 15))", -44, 3, 31 },
    }) |c| {
        errdefer std.debug.print("`{s}`\n", .{c[0]});
        try std.testing.expectEqual(@as(i32, @intCast(civil.daysFromCivil(c[1], c[2], c[3]))), (try testing_util.evalLit(a, c[0])).date);
    }
    try std.testing.expect((try testing_util.evalLit(a, "last_day(CAST(NULL AS DATE))")) == .null);
}

test "TIME builtins and comparisons: the kernels give the row forms' values and nulls, a time read as its instant of one day" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "extract('hour', tm)",                            "extract('minute', tm)",       "extract('second', tm)",
        "epoch(tm)",                                      "epoch_ms(tm)",                "epoch_us(tm)",
        "date_diff('minute', tm, CAST('12:00' AS TIME))", "date_diff('second', tm, tm)", "date_diff('hour', CAST('23:59:59' AS TIME), tm)",
        "tm < '10:30:00'",                                "tm >= CAST('06:00' AS TIME)", "'12:00' = tm",
    }, true);
    const at = struct {
        fn f(al: std.mem.Allocator, b: Batch, src: []const u8, row: usize) !Value {
            var diag: @import("../../lang/sql_parser.zig").Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            return @import("row.zig").evalRow(al, try @import("../../lang/sql_parser.zig").parseExprStr(al, src, &diag), b, row);
        }
    }.f;
    try std.testing.expectEqual(@as(i64, 12), (try at(a, batch, "extract('hour', tm)", 4)).int);
    try std.testing.expectEqual(@as(i64, 34), (try at(a, batch, "extract('minute', tm)", 4)).int);
    try std.testing.expectEqual(@as(i64, 56), (try at(a, batch, "extract('second', tm)", 4)).int);
    try std.testing.expectEqual(@as(i64, 37_800), (try at(a, batch, "epoch(tm)", 0)).int);
    try std.testing.expectEqual(@as(i64, 86_399_999), (try at(a, batch, "epoch_ms(tm)", 3)).int);
    try std.testing.expectEqual(@as(i64, -90), (try at(a, batch, "date_diff('minute', CAST('12:00' AS TIME), tm)", 0)).int);
    try std.testing.expect((try at(a, batch, "tm < '10:30:00.000001'", 0)).bool);
    try std.testing.expect(!(try at(a, batch, "tm < '10:30'", 0)).bool);
}

test "hashing and text builtins: the kernels give the row forms' values, nulls and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "md5(s)",                                     "sha256(s)",                      "xxhash64(s)",               "md5('')",
        "xxhash64(u)",                                "md5(from_base64(to_base64(s)))", "from_base64(to_base64(s))", "from_base64(' aGk= ')",
        "concat_ws('-', s, u)",                       "concat_ws(s, u, u, s)",          "concat_ws('', s)",          "concat_ws(', ', 'a', s, 'b')",
        "concat_ws(u, s, from_base64(to_base64(u)))", "trim(s)",                        "ltrim(u, '0123456789')",    "rtrim(u, '-0123456789')",
        "trim(s, 'pkæ')",                            "trim(s, s)",                     "ltrim(s, 'aé')",           "rtrim(s, '')",
        "rtrim(s)",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "from_base64(u)", "md5(i)", "concat_ws('-', s, null, u)", "concat_ws(null, s)", "xxhash64(d)", "concat_ws('-', i, s, dt)",
    }, false);
}

test "ilike: LIKE of the text and the pattern lowered as lower() lowers them, ASCII and the letters it folds beyond, in the kernel as the row form" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, bool }{
        .{ "'ÁRVORE' ILIKE 'á%'", true },
        .{ "'árvore' ILIKE 'ÁRV_RE'", true },
        .{ "'Apple' ILIKE 'aPPLE'", true },
        .{ "'Apple' ILIKE 'apple_'", false },
        .{ "'ΟΔΟΣ' ILIKE 'οδοσ'", true },
        .{ "'ЖУК' ILIKE '%ук'", true },
        .{ "'ŸES' ILIKE 'ÿ%'", true },
        .{ "'İ' ILIKE 'i'", false },
        .{ "'Straße' ILIKE 'STRASSE'", false },
        .{ "'50% OFF' ILIKE '50%off'", true },
        .{ "'50% OFF' ILIKE '50_off'", false },
        .{ "'50% OFF' ILIKE '50% off'", true },
        .{ "'abc' NOT ILIKE 'A%'", false },
        .{ "ilike('XyZ', '_y_')", true },
    }) |c| {
        errdefer std.debug.print("`{s}`\n", .{c[0]});
        try std.testing.expectEqual(c[1], (try testing_util.evalLit(a, c[0])).bool);
    }
    try std.testing.expect((try testing_util.evalLit(a, "NULL ILIKE 'a'")) == .null);
    try std.testing.expect((try testing_util.evalLit(a, "'a' ILIKE NULL")) == .null);
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "s ILIKE 'P%'",      "s ILIKE '%I%'",                 "s ILIKE u",     "upper(s) ILIKE '%e%'",
        "s NOT ILIKE '%A%'", "ilike(concat(s, 'É'), '%é')", "ilike(s, 'B')", "u ILIKE '2%-%'",
    }, true);
}

test "regexp builtins: the kernels give the row forms' values, nulls and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "regexp_matches(s, 'p.*r')",              "regexp_matches(u, '^[0-9]{4}-')",           "regexp_matches(s, u)",
        "regexp_extract(u, '([0-9]+)-([0-9]+)')", "regexp_extract(u, '([0-9]+)-([0-9]+)', 2)", "regexp_extract(s, '(z)?(i)', 1)",
        "regexp_replace(s, '[aeiou]', '_')",      "regexp_replace(s, '[aeiou]', '_', 'g')",    "regexp_replace(u, '(\\d+)', '<\\1>', 'g')",
        "regexp_replace(s, 'P', 'Q', 'gi')",      "regexp_replace(s, s, u)",                   "regexp_matches(s, 'A') and regexp_matches(u, '-')",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "regexp_matches(s, concat('(', s))", "regexp_replace(s, 'a', 'b', s)", "regexp_replace(s, null, 1 / z)", "regexp_matches(i, '1')",
    }, false);
}

test "json builtins: the kernels give the row forms' values, nulls and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batch = try testBatch(a);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "chars(s)",                                                  "chars(u)",                                       "json_length(chars(s))",
        "json_get(concat('{\"a\":', i, ',\"b\":[1,null]}'), '$.a')", "json_get(concat('{\"k\":\"', s, '\"}'), '$.k')", "json_get('{\"b\":[1,null]}', concat('$.b[', abs(g), ']'))",
        "json_length(concat('[', i, ',', z, ']'))",                  "json_get(chars(s), '$[0]')",
    }, true);
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "json_length(s)", "json_get(s, '$.a')", "json_get(null, 1 / z)", "json_length('{}')", "json_get(u, s)",
    }, false);
}
