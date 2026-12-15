const std = @import("std");

pub const Origin = struct {
    scheme: enum { http, https },
    host: []const u8,
    port: u16,

    pub fn parse(text: []const u8) error{InvalidOrigin}!Origin {
        if (text.len == 0 or text.len > 1024) return error.InvalidOrigin;
        for (text) |ch| if (ch <= 0x20 or ch >= 0x7f or ch == '\\' or ch == '%' or ch == ',') return error.InvalidOrigin;
        const uri = std.Uri.parse(text) catch return error.InvalidOrigin;
        const secure = std.ascii.eqlIgnoreCase(uri.scheme, "https");
        if (!secure and !std.ascii.eqlIgnoreCase(uri.scheme, "http")) return error.InvalidOrigin;
        if (uri.user != null or uri.password != null or !uri.path.isEmpty() or uri.query != null or uri.fragment != null) return error.InvalidOrigin;
        const component = uri.host orelse return error.InvalidOrigin;
        var host = switch (component) {
            .raw, .percent_encoded => |value| value,
        };
        if (host.len >= 2 and host[0] == '[' and host[host.len - 1] == ']') host = host[1 .. host.len - 1];
        if (std.mem.indexOfScalar(u8, host, ':') != null) {
            _ = std.Io.net.IpAddress.parse(host, 0) catch return error.InvalidOrigin;
        } else {
            // Preserve local Docker names, while retaining DNS label limits.
            var buffer: [std.Io.net.HostName.max_len]u8 = undefined;
            if (host.len > buffer.len) return error.InvalidOrigin;
            for (host, 0..) |ch, i| buffer[i] = if (ch == '_') 'a' else ch;
            std.Io.net.HostName.validate(buffer[0..host.len]) catch return error.InvalidOrigin;
        }
        const port = uri.port orelse if (secure) @as(u16, 443) else @as(u16, 80);
        if (port == 0) return error.InvalidOrigin;
        return .{ .scheme = if (secure) .https else .http, .host = host, .port = port };
    }

    pub fn eql(a: Origin, b: Origin) bool {
        if (a.scheme != b.scheme or a.port != b.port) return false;
        if (std.ascii.eqlIgnoreCase(a.host, b.host)) return true;
        const left = std.Io.net.IpAddress.parse(a.host, a.port) catch return false;
        const right = std.Io.net.IpAddress.parse(b.host, b.port) catch return false;
        return std.meta.eql(left, right);
    }

    pub fn matchesAuthority(origin: Origin, authority: []const u8) bool {
        var buffer: [1050]u8 = undefined;
        const url = std.fmt.bufPrint(&buffer, "{s}://{s}", .{ @tagName(origin.scheme), authority }) catch return false;
        const other = Origin.parse(url) catch return false;
        return origin.eql(other);
    }
};

test "HTTP origins normalize host case and default ports" {
    try std.testing.expect((try Origin.parse("HTTPS://Pool.Example:443")).eql(try Origin.parse("https://pool.example")));
    try std.testing.expect((try Origin.parse("http://localhost")).matchesAuthority("LOCALHOST:80"));
    try std.testing.expect((try Origin.parse("https://[::1]:8443")).matchesAuthority("[0:0:0:0:0:0:0:1]:8443"));
    try std.testing.expect((try Origin.parse("http://bitcoin_bitcoind_1:7152")).matchesAuthority("bitcoin_bitcoind_1:7152"));
}

test "HTTP origin comparisons reject other schemes hosts and ports" {
    const origin = try Origin.parse("https://pool.example:8443");
    for ([_][]const u8{ "http://pool.example:8443", "https://pool.example", "https://pool.example.attacker.invalid:8443" }) |text| {
        try std.testing.expect(!origin.eql(try Origin.parse(text)));
    }
    try std.testing.expect(!origin.matchesAuthority("127.0.0.1:7152"));
    try std.testing.expect(!origin.matchesAuthority("pool.example:8443,attacker.invalid"));
}

test "HTTP origins reject credentials paths opaque origins and malformed authorities" {
    for ([_][]const u8{ "", "null", "//pool.example", "ftp://pool.example", "https://", "https://user@pool.example", "https://u:p@pool.example", "https://pool.example/", "https://pool.example/path", "https://pool.example?x=1", "https://pool.example#fragment", "https://pool.example,https://other.example", "https://pool.example\\attacker.invalid", "https://pool%2eexample", "https://pool.example:0", "https://pool.example:65536", "https://pool.example\r\n", "https://bad..example" }) |text| {
        try std.testing.expectError(error.InvalidOrigin, Origin.parse(text));
    }
}
