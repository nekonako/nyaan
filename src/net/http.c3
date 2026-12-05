/**
 * @module nyaan::net::http
 * @description HTTP/1.1 server implementation
 *
 * Every connection runs in its own goroutine. Supports keep-alive,
 * pipelining, chunked request and response bodies, Expect: 100-continue,
 * HEAD, case-insensitive headers, and header/idle/read/write timeouts.
 * Responses up to 32 KiB are sent with Content-Length in a single write;
 * larger ones switch to chunked encoding automatically.
 *
 * Memory: r.alloc is reset after every request, so anything allocated
 * from it (or from nyaan::goroutine::current_allocator()) only lives until the handler
 * returns.
 */
module nyaan::net::http;

import std::io;
import std::time;
import std::core::mem;
import std::core::mem::alloc;
import std::core::string;
import nyaan::goroutine;
import nyaan::net::tcp;
import nyaan::goroutine::lock;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::waitgroup;

faultdef BAD_REQUEST, HEADER_TOO_LARGE, BODY_TOO_LARGE, UNSUPPORTED_VERSION, UNEXPECTED_EOF;

const usz RESPONSE_BUFFER = 32 * 1024;
const int MAX_HEADERS = 64;
const int MAX_RESPONSE_HEADERS = 32;
const int MAX_PARAMS = 8;
const long DRAIN_LIMIT = 256 * 1024;

alias Handler = fn void(ResponseWriter* w, Request* r);

// Names used by earlier versions of this library.
alias HttpHandler = Handler;
alias HttpWriter = ResponseWriter;
alias HttpRequest = Request;

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

struct Buf
{
    char* p;
    usz len;
    usz cap;
}

fn void Buf.reserve(&b, usz n)
{
    if (b.len + n <= b.cap) return;
    usz nc = b.cap ? b.cap * 2 : 4096;
    while (nc < b.len + n) nc *= 2;
    b.p = mem::realloc(b.p, (sz)nc);
    b.cap = nc;
}

fn void Buf.append(&b, char[] s)
{
    if (!s.len) return;
    b.reserve(s.len);
    mem::copy(b.p + b.len, s.ptr, (sz)s.len);
    b.len += s.len;
}

fn void Buf.append_uint(&b, ulong v, uint base = 10)
{
    char[24] tmp;
    int i = 24;
    do
    {
        ulong d = v % base;
        tmp[--i] = (char)(d < 10 ? '0' + d : 'a' + d - 10);
        v /= base;
    } while (v);
    b.append(tmp[i..]);
}

fn char[] Buf.view(&b) => b.p[:b.len];
fn void Buf.free(&b)
{
    if (b.p) mem::free(b.p);
    *b = {};
}

fn char lower(char c) @inline => c >= 'A' && c <= 'Z' ? c + 32 : c;

/** ASCII case-insensitive comparison. */
fn bool eq_fold(String a, String b)
{
    if (a.len != b.len) return false;
    foreach (i, c : a)
    {
        if (lower(c) != lower(b[i])) return false;
    }
    return true;
}

fn String trim_ows(String s) @private
{
    while (s.len && (s[0] == ' ' || s[0] == '\t')) s = s[1..];
    while (s.len && (s[^1] == ' ' || s[^1] == '\t')) s = s[:s.len - 1];
    return s;
}

/** Returns true if the comma separated header value contains token (case-insensitive). */
fn bool has_token(String value, String token) @private
{
    while (value.len)
    {
        usz end = 0;
        while (end < value.len && value[end] != ',') end++;
        if (eq_fold(trim_ows(value[:end]), token)) return true;
        value = end < value.len ? value[end + 1..] : "";
    }
    return false;
}

fn long parse_uint(String s, uint base = 10) @private
{
    if (!s.len || s.len > 16) return -1;
    long v = 0;
    foreach (c : s)
    {
        int d;
        switch
        {
            case c >= '0' && c <= '9': d = c - '0';
            case base == 16 && c >= 'a' && c <= 'f': d = c - 'a' + 10;
            case base == 16 && c >= 'A' && c <= 'F': d = c - 'A' + 10;
            default: return -1;
        }
        v = v * base + d;
    }
    return v;
}

fn int hex_val(char c) @private
{
    switch
    {
        case c >= '0' && c <= '9': return c - '0';
        case c >= 'a' && c <= 'f': return c - 'a' + 10;
        case c >= 'A' && c <= 'F': return c - 'A' + 10;
        default: return -1;
    }
}

/** Decodes %XX escapes (and '+' as space when plus is true). */
fn String url_decode(Allocator alloc, String s, bool plus = true)
{
    char* out = alloc::malloc(alloc, (sz)s.len + 1);
    usz n = 0;
    for (usz i = 0; i < s.len; i++)
    {
        char c = s[i];
        if (c == '%' && i + 2 < s.len + 0 && hex_val(s[i + 1]) >= 0 && hex_val(s[i + 2]) >= 0)
        {
            c = (char)(hex_val(s[i + 1]) * 16 + hex_val(s[i + 2]));
            i += 2;
        }
        else if (plus && c == '+')
        {
            c = ' ';
        }
        out[n++] = c;
    }
    out[n] = 0;
    return (String)out[:n];
}

fn String status_text(int code)
{
    switch (code)
    {
        case 100: return "Continue";
        case 101: return "Switching Protocols";
        case 200: return "OK";
        case 201: return "Created";
        case 202: return "Accepted";
        case 204: return "No Content";
        case 206: return "Partial Content";
        case 301: return "Moved Permanently";
        case 302: return "Found";
        case 303: return "See Other";
        case 304: return "Not Modified";
        case 307: return "Temporary Redirect";
        case 308: return "Permanent Redirect";
        case 400: return "Bad Request";
        case 401: return "Unauthorized";
        case 403: return "Forbidden";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 408: return "Request Timeout";
        case 409: return "Conflict";
        case 411: return "Length Required";
        case 413: return "Content Too Large";
        case 415: return "Unsupported Media Type";
        case 422: return "Unprocessable Content";
        case 429: return "Too Many Requests";
        case 431: return "Request Header Fields Too Large";
        case 500: return "Internal Server Error";
        case 501: return "Not Implemented";
        case 502: return "Bad Gateway";
        case 503: return "Service Unavailable";
        case 504: return "Gateway Timeout";
        case 505: return "HTTP Version Not Supported";
        default: return "Status";
    }
}

// ---------------------------------------------------------------------------
// Request
// ---------------------------------------------------------------------------

struct Header
{
    String name;
    String value;
}

struct Param
{
    String name;
    String value;
}

/**
 * An incoming request. All strings point into connection buffers and are
 * only valid while the handler runs.
 */
struct Request
{
    String method;
    String target;  // raw request target, e.g. "/a/b?x=1"
    String path;  // "/a/b"
    String raw_query;  // "x=1"
    String proto;  // "HTTP/1.1"
    int proto_minor;
    Header[MAX_HEADERS] headers;
    int nheaders;
    long content_length;  // -1 if unknown (chunked or none)
    bool chunked;
    bool expect_continue;
    BodyReader body;
    Param[MAX_PARAMS] params;
    int nparams;
    String pattern;  // matched ServeMux pattern
    Allocator alloc;  // per-request allocator, reset after the response
    tcp::Conn* conn;
    ConnState* cs;
}

/** Returns the first value of header name (case-insensitive) or "". */
fn String Request.header(&r, String name)
{
    for (int i = 0; i < r.nheaders; i++)
    {
        if (eq_fold(r.headers[i].name, name)) return r.headers[i].value;
    }
    return "";
}

fn bool Request.has_header(&r, String name)
{
    for (int i = 0; i < r.nheaders; i++)
    {
        if (eq_fold(r.headers[i].name, name)) return true;
    }
    return false;
}

/** Value of path wildcard {name} from the matched pattern, or "". */
fn String Request.param(&r, String name)
{
    for (int i = 0; i < r.nparams; i++)
    {
        if (r.params[i].name == name) return r.params[i].value;
    }
    return "";
}

/** First value of query parameter name (URL-decoded), or "". */
fn String Request.query(&r, String name)
{
    String q = r.raw_query;
    while (q.len)
    {
        usz end = 0;
        while (end < q.len && q[end] != '&') end++;
        String kv = q[:end];
        usz eq = 0;
        while (eq < kv.len && kv[eq] != '=') eq++;
        String k = kv[:eq];
        if (k == name || url_decode(r.alloc, k) == name)
        {
            return eq < kv.len ? url_decode(r.alloc, kv[eq + 1..]) : "";
        }
        q = end < q.len ? q[end + 1..] : "";
    }
    return "";
}

/**
 * Reads the whole body (up to max bytes) into r.alloc.
 * Returns BODY_TOO_LARGE if it is larger.
 */
fn char[]? Request.read_body(&r, usz max = 10 * 1024 * 1024)
{
    Buf b;
    defer b.free();
    char[8192] tmp;
    while (true)
    {
        sz n = r.body.read(&tmp)!;
        if (n == 0) break;
        if (b.len + (usz)n > max) return BODY_TOO_LARGE~;
        b.append(tmp[:(usz)n]);
    }
    char* out = alloc::malloc(r.alloc, (sz)b.len + 1);
    if (b.len) mem::copy(out, b.p, (sz)b.len);
    out[b.len] = 0;
    return out[:b.len];
}

/** Body reader: handles Content-Length, chunked encoding and 100-continue. */
struct BodyReader (InStream)
{
    ConnState* cs;
    long remaining;
    long chunk_left;
    bool chunked;
    bool eof;
    bool continue_pending;
}

fn sz? BodyReader.read(&b, char[] buf) @dynamic
{
    if (b.eof || !buf.len) return 0;
    ConnState* cs = b.cs;
    if (b.continue_pending)
    {
        b.continue_pending = false;
        if (!cs.w.head_sent)(void)cs.conn.write("HTTP/1.1 100 Continue\r\n\r\n");
    }
    if (!b.chunked)
    {
        if (b.remaining <= 0)
        {
            b.eof = true;
            return 0;
        }
        usz want = buf.len < (usz)b.remaining ? buf.len : (usz)b.remaining;
        usz n = cs.read_some(buf[:want])!;
        b.remaining -= (long)n;
        if (b.remaining == 0) b.eof = true;
        return (sz)n;
    }
    if (b.chunk_left == 0)
    {
        String line = cs.read_line()!;
        usz semi = 0;
        while (semi < line.len && line[semi] != ';') semi++;
        long size = parse_uint(trim_ows(line[:semi]), 16);
        if (size < 0) return BAD_REQUEST~;
        if (size == 0)
        {
            // Trailers until an empty line.
            while (cs.read_line()!.len) {}
            b.eof = true;
            return 0;
        }
        b.chunk_left = size;
    }
    usz want = buf.len < (usz)b.chunk_left ? buf.len : (usz)b.chunk_left;
    usz n = cs.read_some(buf[:want])!;
    b.chunk_left -= (long)n;
    if (b.chunk_left == 0 && cs.read_line()!.len) return BAD_REQUEST~;
    return (sz)n;
}

fn char? BodyReader.read_byte(&b) @dynamic => io::read_byte_using_read(b);

// ---------------------------------------------------------------------------
// ResponseWriter
// ---------------------------------------------------------------------------

/**
 * Builds the response. Implements OutStream, so io::fprintf(w, ...) works.
 * Set headers before the first write; the status defaults to 200.
 */
struct ResponseWriter (OutStream)
{
    ConnState* cs;
    int status;
    Header[MAX_RESPONSE_HEADERS] headers;
    int nheaders;
    bool head_sent;
    bool chunked;
    bool head_only;
    bool keep_alive;
    bool failed;
    long content_length;  // explicitly set by the handler, -1 if not
    long written;
}

/** Sets header name to value, replacing any previous value. */
fn void ResponseWriter.set_header(&w, String name, String value)
{
    for (int i = 0; i < w.nheaders; i++)
    {
        if (eq_fold(w.headers[i].name, name))
        {
            w.headers[i].value = value.copy(w.cs.req.alloc);
            return;
        }
    }
    w.add_header(name, value);
}

/** Adds a header line (allows repeated headers such as Set-Cookie). */
fn void ResponseWriter.add_header(&w, String name, String value)
{
    if (w.nheaders == MAX_RESPONSE_HEADERS) return;
    Allocator a = w.cs.req.alloc;
    if (eq_fold(name, "Content-Length"))
    {
        w.content_length = parse_uint(trim_ows(value));
        return;
    }
    w.headers[w.nheaders++] = { name.copy(a), value.copy(a) };
}

fn String ResponseWriter.get_header(&w, String name)
{
    for (int i = 0; i < w.nheaders; i++)
    {
        if (eq_fold(w.headers[i].name, name)) return w.headers[i].value;
    }
    return "";
}

/** Sets the status code. Must be called before the body is written. */
fn void ResponseWriter.write_header(&w, int status)
{
    if (w.head_sent || w.written) return;
    w.status = status;
}

fn bool body_allowed(int status) @private => status >= 200 && status != 204 && status != 304;

fn void ResponseWriter.build_head(&w, Buf* out, long length)
{
    ConnState* cs = w.cs;
    out.append(cs.req.proto_minor == 0 ? "HTTP/1.0 " : "HTTP/1.1 ");
    out.append_uint((ulong)w.status);
    out.append(" ");
    out.append(status_text(w.status));
    out.append("\r\n");
    bool has_type = false;
    for (int i = 0; i < w.nheaders; i++)
    {
        Header* h = &w.headers[i];
        if (eq_fold(h.name, "Content-Type")) has_type = true;
        if (eq_fold(h.name, "Connection") && has_token(h.value, "close")) w.keep_alive = false;
        out.append(h.name);
        out.append(": ");
        out.append(h.value);
        out.append("\r\n");
    }
    if (body_allowed(w.status))
    {
        if (!has_type && (length != 0 || w.chunked)) out.append("Content-Type: text/plain; charset=utf-8\r\n");
        if (w.chunked)
        {
            out.append("Transfer-Encoding: chunked\r\n");
        }
        else if (length >= 0)
        {
            out.append("Content-Length: ");
            out.append_uint((ulong)length);
            out.append("\r\n");
        }
    }
    if (cs.srv.closing()) w.keep_alive = false;
    if (!w.keep_alive)
    {
        out.append("Connection: close\r\n");
    }
    else if (cs.req.proto_minor == 0)
    {
        out.append("Connection: keep-alive\r\n");
    }
    out.append("\r\n");
}

fn void? ResponseWriter.send(&w, char[] data)
{
    if (w.failed) return tcp::CLOSED~;
    if (catch err = w.cs.conn.write(data))
    {
        w.failed = true;
        w.keep_alive = false;
        return err~;
    }
}

/** Sends the header now and switches to streaming (chunked unless Content-Length was set). */
fn void? ResponseWriter.start_stream(&w)
{
    if (w.head_sent) return;
    ConnState* cs = w.cs;
    w.head_sent = true;
    long length = -1;
    if (body_allowed(w.status))
    {
        if (w.content_length >= 0)
        {
            length = w.content_length;
        }
        else if (cs.req.proto_minor >= 1)
        {
            w.chunked = true;
        }
        else
        {
            w.keep_alive = false;  // HTTP/1.0: body ends when the connection closes
        }
    }
    cs.out.len = 0;
    w.build_head(&cs.out, length);
    if (cs.body.len && !w.head_only && body_allowed(w.status)) w.frame(&cs.out, cs.body.view());
    cs.body.len = 0;
    w.send(cs.out.view())!;
}

fn void ResponseWriter.frame(&w, Buf* out, char[] data)
{
    if (w.chunked)
    {
        out.append_uint(data.len, 16);
        out.append("\r\n");
        out.append(data);
        out.append("\r\n");
        return;
    }
    out.append(data);
}

fn sz? ResponseWriter.write(&w, char[] data) @dynamic
{
    if (w.failed) return tcp::CLOSED~;
    if (!data.len) return 0;
    w.written += (long)data.len;
    if (w.head_only || !body_allowed(w.status)) return (sz)data.len;
    ConnState* cs = w.cs;
    if (!w.head_sent)
    {
        if (cs.body.len + data.len <= RESPONSE_BUFFER)
        {
            cs.body.append(data);
            return (sz)data.len;
        }
        w.start_stream()!;
    }
    if (w.chunked)
    {
        cs.out.len = 0;
        w.frame(&cs.out, data);
        w.send(cs.out.view())!;
    }
    else
    {
        w.send(data)!;
    }
    return (sz)data.len;
}

fn void? ResponseWriter.write_byte(&w, char c) @dynamic
{
    char[1] b = { c };
    w.write(&b)!;
}

/** Writes a string to the body. */
fn void? ResponseWriter.print(&w, String s) => (void)w.write(s)!;

/** Sends everything buffered so far to the client now (switches to streaming, like Go's Flush). */
fn void? ResponseWriter.flush_now(&w) => w.start_stream();

// io::fprintfn() flushes after every call; keep buffering so small responses get a Content-Length.
fn void? ResponseWriter.flush(&w) @dynamic {}

/** Completes the response. Called by the server after the handler returns. */
fn void? ResponseWriter.finish(&w)
{
    ConnState* cs = w.cs;
    if (!w.head_sent)
    {
        w.head_sent = true;
        long length = w.content_length >= 0 && w.head_only ? w.content_length : (long)w.written;
        cs.out.len = 0;
        w.build_head(&cs.out, length);
        if (!w.head_only && body_allowed(w.status)) cs.out.append(cs.body.view());
        cs.body.len = 0;
        w.send(cs.out.view())!;
        return;
    }
    if (w.chunked && !w.head_only) w.send("0\r\n\r\n")!;
    if (w.content_length >= 0 && w.content_length != w.written && !w.head_only) w.keep_alive = false;
}

// Convenience helpers --------------------------------------------------------

/** Writes body with the given status and content type. */
fn void write(ResponseWriter* w, int status, String content_type, char[] body)
{
    w.set_header("Content-Type", content_type);
    w.write_header(status);
    (void)w.write(body);
}

fn void write_html(ResponseWriter* w, int status, String html) => write(w, status, "text/html; charset=utf-8", html);
fn void write_json(ResponseWriter* w, int status, String json) => write(w, status, "application/json", json);
fn void write_text(ResponseWriter* w, int status, String text) => write(w, status, "text/plain; charset=utf-8", text);

/** Replies with a plain-text error message, like Go's http.Error. */
fn void error(ResponseWriter* w, String msg, int status)
{
    w.set_header("X-Content-Type-Options", "nosniff");
    write(w, status, "text/plain; charset=utf-8", msg);
    (void)w.write("\n");
}

fn void not_found(ResponseWriter* w, Request* r) => error(w, "404 page not found", 404);

fn void redirect(ResponseWriter* w, String url, int status = 302)
{
    w.set_header("Location", url);
    w.write_header(status);
}

// ---------------------------------------------------------------------------
// ServeMux
// ---------------------------------------------------------------------------

struct Route @private
{
    String pattern;
    String method;  // "" matches any method
    String[] segs;  // "{name}" segments are wildcards
    String rest;  // name of a trailing {name...} wildcard
    bool prefix;  // pattern ends with '/' (matches the whole subtree)
    int score;
    Handler h;
}

struct RouteTable @private
{
    usz n;
    Route** items;
}

/**
 * Request router. Patterns are "[METHOD ]PATH" where PATH segments may be
 * "{name}" (one segment), a final "{name...}" (rest of the path) or "{$}"
 * (exact match of a path ending in '/'). A PATH ending in '/' matches the
 * whole subtree. The most specific matching pattern wins. GET patterns also
 * serve HEAD. Unknown paths get 404, known paths with the wrong method 405.
 */
struct ServeMux
{
    Lock l;
    RouteTable* table;
    Handler not_found;
}

ServeMux default_mux;

fn ServeMux* new_mux() => mem::new(ServeMux);

/** Registers handler for pattern. Safe to call while serving. */
fn void ServeMux.handle(&m, String pattern, Handler h)
{
    Route* rt = mem::new(Route);
    pattern = pattern.copy(mem);
    rt.pattern = pattern;
    rt.h = h;
    String path = trim_ows(pattern);
    usz sp = 0;
    while (sp < path.len && path[sp] != ' ' && path[sp] != '/') sp++;
    if (sp < path.len && path[sp] == ' ')
    {
        rt.method = path[:sp];
        path = trim_ows(path[sp..]);
    }
    if (!path.len || path[0] != '/') abort("http: pattern must start with '/' (got \"%s\")", pattern);

    String[] segs = mem::new_array(String, (sz)path.len);
    usz n = 0;
    usz pos = 1;
    int score = 0;
    while (pos < path.len)
    {
        usz end = pos;
        while (end < path.len && path[end] != '/') end++;
        String seg = path[pos : end - pos];
        if (seg == "{$}")
        {
            pos = path.len + 1;
            break;
        }
        if (seg.len > 5 && seg.starts_with("{") && seg.ends_with("...}"))
        {
            rt.rest = seg[1 : seg.len - 5];
            pos = path.len + 1;
            break;
        }
        segs[n++] = seg;
        score += seg.len && seg[0] == '{' ? 2 : 3;
        pos = end + 1;
    }
    // A pattern like "/static/" (not "/static/{$}") matches its subtree.
    rt.prefix = !rt.rest.len && path[^1] == '/' && !path.ends_with("{$}");
    rt.segs = segs[:n];
    rt.score = score * 4 + (rt.prefix || rt.rest.len ? 0 : 2) + (rt.method.len ? 1 : 0);

    m.l.lock();
    RouteTable* old = lock::@aload(m.table);
    RouteTable* t = mem::new(RouteTable);
    t.n = old ? old.n + 1 : 1;
    t.items = mem::new_array(Route*, (sz)t.n);
    for (usz i = 0; old && i < old.n; i++) t.items[i] = old.items[i];
    t.items[t.n - 1] = rt;
    lock::@astore(m.table, t);  // old tables are leaked on purpose: readers may still use them
    m.l.unlock();
}

fn bool Route.match_path(&rt, String path, Request* r)
{
    if (!path.len || path[0] != '/') return false;
    usz pos = 1;
    int np = 0;
    foreach (seg : rt.segs)
    {
        if (pos > path.len) return false;
        usz end = pos;
        while (end < path.len && path[end] != '/') end++;
        String s = path[pos : end - pos];
        if (seg.len && seg[0] == '{')
        {
            if (!s.len) return false;
            if (r && np < MAX_PARAMS) r.params[np++] = { seg[1 : seg.len - 2], s };
        }
        else if (s != seg)
        {
            return false;
        }
        pos = end + 1;
    }
    if (rt.rest.len)
    {
        if (pos > path.len && rt.segs.len) return false;
        if (r && np < MAX_PARAMS) r.params[np++] = { rt.rest, pos < path.len ? path[pos..] : "" };
    }
    else if (rt.prefix)
    {
        // Pattern "/a/" needs "/a/..." ; pattern "/" matches everything.
        if (rt.segs.len && pos > path.len) return false;
    }
    else
    {
        // Exact: consumed the whole path. "/a/{$}" needs the trailing slash.
        bool trailing = rt.pattern.ends_with("{$}");
        if (trailing ? pos != path.len : pos != path.len + 1) return false;
        if (!rt.segs.len && path != "/") return false;
    }
    if (r) r.nparams = np;
    return true;
}

fn bool method_matches(String route_method, String method) @private
{
    return !route_method.len || route_method == method || (method == "HEAD" && route_method == "GET");
}

/** Finds the handler for r, filling r.params/r.pattern. Never returns null. */
fn Handler ServeMux.find(&m, Request* r, ResponseWriter* w)
{
    RouteTable* t = lock::@aload(m.table);
    Route* best = null;
    int best_score = 0;
    bool path_matched = false;
    for (usz i = 0; t && i < t.n; i++)
    {
        Route* rt = t.items[i];
        // An explicit method match beats the HEAD->GET fallback at equal score.
        int score = rt.score * 2 + (rt.method == r.method ? 1 : 0);
        if (best && score <= best_score) continue;
        if (!rt.match_path(r.path, null)) continue;
        path_matched = true;
        if (!method_matches(rt.method, r.method)) continue;
        best = rt;
        best_score = score;
    }
    if (best)
    {
        best.match_path(r.path, r);
        r.pattern = best.pattern;
        return best.h;
    }
    if (path_matched)
    {
        Buf allow;
        defer allow.free();
        for (usz i = 0; i < t.n; i++)
        {
            Route* rt = t.items[i];
            if (!rt.method.len || !rt.match_path(r.path, null)) continue;
            if (allow.len) allow.append(", ");
            allow.append(rt.method);
        }
        w.set_header("Allow", (String)allow.view());
        return &method_not_allowed;
    }
    return m.not_found ?: &not_found;
}

fn void method_not_allowed(ResponseWriter* w, Request* r) @private => error(w, "405 method not allowed", 405);

/** Dispatches the request to the matching handler. */
fn void ServeMux.serve(&m, ResponseWriter* w, Request* r)
{
    Handler h = m.find(r, w);
    h(w, r);
}

fn void ServeMux.handle_method(&m, String method, String path, Handler h)
{
    // Helpers register exact paths: "/" means only "/", not the whole tree.
    String p = path.ends_with("/") ? string::tformat("%s %s{$}", method, path) : string::tformat("%s %s", method, path);
    m.handle(p, h);
}

fn void ServeMux.get(&m, String path, Handler h) => m.handle_method("GET", path, h);
fn void ServeMux.post(&m, String path, Handler h) => m.handle_method("POST", path, h);
fn void ServeMux.put(&m, String path, Handler h) => m.handle_method("PUT", path, h);
fn void ServeMux.delete(&m, String path, Handler h) => m.handle_method("DELETE", path, h);
fn void ServeMux.patch(&m, String path, Handler h) => m.handle_method("PATCH", path, h);
fn void ServeMux.head(&m, String path, Handler h) => m.handle_method("HEAD", path, h);
fn void ServeMux.options(&m, String path, Handler h) => m.handle_method("OPTIONS", path, h);

/** Registers on the default mux. */
fn void handle(String pattern, Handler h) => default_mux.handle(pattern, h);
fn void get(String path, Handler h) => default_mux.get(path, h);
fn void post(String path, Handler h) => default_mux.post(path, h);
fn void put(String path, Handler h) => default_mux.put(path, h);
fn void delete(String path, Handler h) => default_mux.delete(path, h);
fn void patch(String path, Handler h) => default_mux.patch(path, h);
fn void head(String path, Handler h) => default_mux.head(path, h);
fn void options(String path, Handler h) => default_mux.options(path, h);

// ---------------------------------------------------------------------------
// Connection handling
// ---------------------------------------------------------------------------

struct ConnState
{
    tcp::Conn conn;
    Server* srv;
    char* rbuf;
    usz rcap;
    usz rpos;
    usz rend;
    usz body_base;  // compaction boundary while reading the body
    Buf out;
    Buf body;
    Request req;
    ResponseWriter w;
}

/** Reads into the buffer, compacting it down to body_base when full. */
fn usz? ConnState.fill(&cs)
{
    if (cs.rend == cs.rcap)
    {
        if (cs.rpos == cs.body_base) return HEADER_TOO_LARGE~;
        usz n = cs.rend - cs.rpos;
        mem::move(cs.rbuf + cs.body_base, cs.rbuf + cs.rpos, (sz)n);
        cs.rpos = cs.body_base;
        cs.rend = cs.body_base + n;
    }
    sz n = cs.conn.read(cs.rbuf[cs.rend : cs.rcap - cs.rend])!;
    if (n == 0) return UNEXPECTED_EOF~;
    cs.rend += (usz)n;
    return (usz)n;
}

/** Reads body bytes: buffered first, then directly from the socket. */
fn usz? ConnState.read_some(&cs, char[] buf)
{
    usz avail = cs.rend - cs.rpos;
    if (avail)
    {
        usz n = avail < buf.len ? avail : buf.len;
        mem::copy(buf.ptr, cs.rbuf + cs.rpos, (sz)n);
        cs.rpos += n;
        return n;
    }
    sz n = cs.conn.read(buf)!;
    if (n == 0) return UNEXPECTED_EOF~;
    return (usz)n;
}

/** Reads a CRLF (or LF) terminated line from the body area, without the terminator. */
fn String? ConnState.read_line(&cs)
{
    usz scan = cs.rpos;
    while (true)
    {
        for (; scan < cs.rend; scan++)
        {
            if (cs.rbuf[scan] != '\n') continue;
            String line = (String)cs.rbuf[cs.rpos : scan - cs.rpos];
            cs.rpos = scan + 1;
            if (line.len && line[^1] == '\r') line = line[:line.len - 1];
            return line;
        }
        usz off = scan - cs.rpos;
        cs.fill()!;
        scan = cs.rpos + off;
    }
}

/** Reads and parses the next request head. Returns false on clean EOF. */
fn bool? ConnState.read_request(&cs)
{
    // Move pipelined bytes to the front: header strings then live in [0, head_end).
    usz left = cs.rend - cs.rpos;
    if (cs.rpos && left) mem::move(cs.rbuf, cs.rbuf + cs.rpos, (sz)left);
    cs.rpos = 0;
    cs.rend = left;
    cs.body_base = 0;

    Server* srv = cs.srv;
    cs.conn.set_read_timeout(left ? srv.read_header_timeout : srv.idle_timeout);
    usz scan = 0;
    usz limit = srv.max_header_bytes;
    usz head_end;
    while (true)
    {
        bool found = false;
        for (; scan + 3 < cs.rend; scan++)
        {
            if (cs.rbuf[scan + 3] != '\n') continue;
            if (cs.rbuf[scan] == '\r' && cs.rbuf[scan + 1] == '\n' && cs.rbuf[scan + 2] == '\r')
            {
                found = true;
                break;
            }
        }
        if (found)
        {
            head_end = scan + 4;
            break;
        }
        if (cs.rend >= limit) return HEADER_TOO_LARGE~;
        bool was_empty = cs.rend == 0;
        sz? n = cs.conn.read(cs.rbuf[cs.rend : limit - cs.rend]);
        if (catch err = n)
        {
            if (was_empty) return false;  // idle connection timed out / closed
            return err~;
        }
        if (n == 0)
        {
            if (was_empty) return false;
            return UNEXPECTED_EOF~;
        }
        if (was_empty) cs.conn.set_read_timeout(srv.read_header_timeout);
        cs.rend += (usz)n;
    }
    cs.rpos = head_end;
    cs.body_base = head_end;
    return cs.parse_head((String)cs.rbuf[:head_end - 4]);
}

fn bool? ConnState.parse_head(&cs, String head)
{
    Request* r = &cs.req;
    // Request line
    usz eol = 0;
    while (eol < head.len && head[eol] != '\n') eol++;
    String line = head[:eol];
    if (line.len && line[^1] == '\r') line = line[:line.len - 1];
    String rest = eol < head.len ? head[eol + 1..] : "";

    usz sp1 = 0;
    while (sp1 < line.len && line[sp1] != ' ') sp1++;
    if (sp1 == 0 || sp1 == line.len) return BAD_REQUEST~;
    usz sp2 = line.len;
    while (sp2 > sp1 && line[sp2 - 1] != ' ') sp2--;
    if (sp2 <= sp1 + 1) return BAD_REQUEST~;
    r.method = line[:sp1];
    r.target = trim_ows(line[sp1 + 1 : sp2 - sp1 - 2]);
    r.proto = line[sp2..];
    foreach (c : r.method)
    {
        if (c < 'A' || c > 'Z') return BAD_REQUEST~;
    }
    if (r.proto == "HTTP/1.1")
    {
        r.proto_minor = 1;
    }
    else if (r.proto == "HTTP/1.0")
    {
        r.proto_minor = 0;
    }
    else
    {
        return r.proto.starts_with("HTTP/") ? UNSUPPORTED_VERSION~ : BAD_REQUEST~;
    }
    String target = r.target;
    if (target.starts_with("http://") || target.starts_with("https://"))
    {
        usz p = target[0] == 'h' && target[4] == 's' ? 8 : 7;
        while (p < target.len && target[p] != '/') p++;
        target = p < target.len ? target[p..] : "/";
    }
    if (!target.len || (target[0] != '/' && target != "*")) return BAD_REQUEST~;
    usz q = 0;
    while (q < target.len && target[q] != '?') q++;
    r.path = target[:q];
    r.raw_query = q < target.len ? target[q + 1..] : "";

    // Headers
    r.nheaders = 0;
    while (rest.len)
    {
        eol = 0;
        while (eol < rest.len && rest[eol] != '\n') eol++;
        String h = rest[:eol];
        rest = eol < rest.len ? rest[eol + 1..] : "";
        if (h.len && h[^1] == '\r') h = h[:h.len - 1];
        if (!h.len) continue;
        if (h[0] == ' ' || h[0] == '\t') return BAD_REQUEST~;  // obsolete line folding
        usz colon = 0;
        while (colon < h.len && h[colon] != ':') colon++;
        if (colon == 0 || colon == h.len) return BAD_REQUEST~;
        String name = h[:colon];
        foreach (c : name)
        {
            if (c == ' ' || c == '\t') return BAD_REQUEST~;
        }
        if (r.nheaders == MAX_HEADERS) return HEADER_TOO_LARGE~;
        r.headers[r.nheaders++] = { name, trim_ows(h[colon + 1..]) };
    }

    // Body framing
    r.content_length = -1;
    r.chunked = false;
    String te = r.header("Transfer-Encoding");
    if (te.len)
    {
        if (!eq_fold(te, "chunked") || r.proto_minor == 0) return BAD_REQUEST~;
        r.chunked = true;
    }
    else
    {
        String cl = "";
        for (int i = 0; i < r.nheaders; i++)
        {
            if (!eq_fold(r.headers[i].name, "Content-Length")) continue;
            if (cl.len && cl != r.headers[i].value) return BAD_REQUEST~;
            cl = r.headers[i].value;
        }
        if (cl.len)
        {
            r.content_length = parse_uint(cl);
            if (r.content_length < 0) return BAD_REQUEST~;
        }
    }
    if (r.proto_minor == 1 && !r.has_header("Host")) return BAD_REQUEST~;
    r.expect_continue = r.proto_minor == 1 && eq_fold(r.header("Expect"), "100-continue");
    return true;
}

fn bool Request.wants_close(&r)
{
    String c = r.header("Connection");
    if (r.proto_minor == 0) return !has_token(c, "keep-alive");
    return has_token(c, "close");
}

fn void ConnState.reply_error(&cs, int status, String msg)
{
    cs.out.len = 0;
    cs.out.append("HTTP/1.1 ");
    cs.out.append_uint((ulong)status);
    cs.out.append(" ");
    cs.out.append(status_text(status));
    cs.out.append("\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\nContent-Length: ");
    cs.out.append_uint(msg.len);
    cs.out.append("\r\n\r\n");
    cs.out.append(msg);
    cs.conn.set_write_timeout(time::sec(5));
    (void)cs.conn.write(cs.out.view());
}

fn void serve_conn(ConnState* cs) @private
{
    Server* srv = cs.srv;
    cs.rcap = srv.max_header_bytes + 16 * 1024;
    cs.rbuf = mem::malloc((sz)cs.rcap);
    Allocator alloc = goroutine::current_allocator();
    Goroutine* g = scheduler::current();

    while (!srv.closing())
    {
        Request* r = &cs.req;
        *r = { .cs = cs, .conn = &cs.conn, .alloc = alloc };
        bool? ok = cs.read_request();
        if (catch err = ok)
        {
            switch (err)
            {
                case HEADER_TOO_LARGE: cs.reply_error(431, "request header too large");
                case UNSUPPORTED_VERSION: cs.reply_error(505, "unsupported HTTP version");
                case BAD_REQUEST: cs.reply_error(400, "bad request");
                case tcp::TIMEOUT: cs.reply_error(408, "request timeout");
                default: break;
            }
            break;
        }
        if (!ok) break;

        cs.conn.set_read_timeout(srv.read_timeout);
        cs.conn.set_write_timeout(srv.write_timeout);
        r.body = {
            .cs = cs,
            .chunked = r.chunked,
            .remaining = r.content_length > 0 ? r.content_length : 0,
            .eof = !r.chunked && r.content_length <= 0,
            .continue_pending = r.expect_continue,
        };
        ResponseWriter* w = &cs.w;
        *w = {
            .cs = cs,
            .status = 200,
            .head_only = r.method == "HEAD",
            .keep_alive = !r.wants_close(),
            .content_length = -1,
        };
        cs.out.len = 0;
        cs.body.len = 0;

        srv.handler.serve(w, r);

        if (catch w.finish()) break;
        if (!w.keep_alive) break;
        // Discard any unread body so the next request starts at the right place.
        if (!r.body.eof)
        {
            if (r.body.continue_pending) break;  // client is still waiting for 100-continue
            cs.conn.set_read_timeout(time::sec(5));
            char[4096] tmp;
            long drained = 0;
            while (drained <= DRAIN_LIMIT)
            {
                sz? n = r.body.read(&tmp);
                if (catch n) break;
                if (n == 0) break;
                drained += n;
            }
            if (!r.body.eof) break;
        }
        if (g) g.arena.reset();
    }
    (void)cs.conn.close();
    mem::free(cs.rbuf);
    cs.out.free();
    cs.body.free();
    mem::free(cs);
    srv.conns.done();
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

struct Server
{
    String addr;
    ServeMux* handler;  // null: the default mux
    Duration read_header_timeout;  // time to receive the request head
    Duration read_timeout;  // time to read the body (0: none)
    Duration write_timeout;  // time to write the response (0: none)
    Duration idle_timeout;  // keep-alive idle time between requests
    usz max_header_bytes;
    bool quiet;  // do not print the listening address
    tcp::Listener* listener;
    int stopping;
    WaitGroup conns;
}

fn void Server.defaults(&s)
{
    if (!s.handler) s.handler = &default_mux;
    if (!(long)s.read_header_timeout) s.read_header_timeout = time::sec(10);
    if (!(long)s.read_timeout) s.read_timeout = time::sec(60);
    if (!(long)s.idle_timeout) s.idle_timeout = time::sec(60);
    if (!(long)s.write_timeout) s.write_timeout = time::sec(60);
    if (!s.max_header_bytes) s.max_header_bytes = 16 * 1024;
}

fn bool Server.closing(&s) => lock::@aload(s.stopping) != 0;

/** Accepts connections on l and serves them until close() is called. */
fn void? Server.serve(&s, tcp::Listener* l)
{
    s.defaults();
    s.listener = l;
    s.conns.add(1);  // shutdown() also waits for this accept loop to exit
    defer s.conns.done();
    while (true)
    {
        tcp::Conn? c = l.accept();
        if (catch err = c)
        {
            if (s.closing() || err == tcp::CLOSED) return;
            goroutine::sleep(time::ms(5));
            continue;
        }
        if (s.closing())
        {
            (void)c.close();
            return;
        }
        ConnState* cs = mem::new(ConnState);
        cs.conn = c;
        cs.srv = s;
        s.conns.add(1);
        goroutine::@go(&serve_conn, cs);
    }
}

/** Listens on s.addr and serves. Blocks until close() is called. */
fn void? Server.listen_and_serve(&s)
{
    tcp::Listener* l = tcp::listen(s.addr)!;
    if (!s.quiet)
    {
        io::printfn("");
        io::printfn("=^._.^= ∫ listening on %s", s.addr);
        io::printfn("");
    }
    defer l.free();
    s.serve(l)!;
}

/**
 * Stops accepting connections, lets in-flight requests finish (keep-alive
 * connections are closed after their current response) and waits for them.
 */
fn void Server.shutdown(&s)
{
    lock::@astore(s.stopping, 1);
    if (s.listener) s.listener.close();
    s.conns.wait();
}

/** Listens on addr (e.g. ":8080") and serves mux (default mux if null). Blocks. */
fn void? listen_and_serve(String addr, ServeMux* mux = null)
{
    Server* s = mem::new(Server, { .addr = addr, .handler = mux });
    s.listen_and_serve()!;
}

/** Kept for compatibility: serve the default mux on host:port. */
fn void serve(String host, int port)
{
    String addr = string::format(mem, "%s:%d", host, port);
    if (catch err = listen_and_serve(addr)) io::eprintfn("http: cannot listen on %s: %s", addr, err);
}
