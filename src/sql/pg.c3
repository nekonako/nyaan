/**  
 * @module nyaan::sql::pg  
 * @description PostgreSQL driver (pgwire v3, plaintext, MD5/cleartext/SCRAM auth).  
 *  
 *   PgConn* c = pg::connect("127.0.0.1:5432", "user", "pass", "db")!;  
 *   PgRows* r = c.query("SELECT id, name FROM users")!;  
 *   while (r.next()) io::printfn("%s %s", r.col(0), r.col(1));  
 *   r.close();  
 *   c.close();  
 *  
 * Limitations: no TLS, text format only, one in-flight query per conn.  
 */
module nyaan::sql::pg @feat(LINUX, X86_64);

import nyaan::net::tcp;
import nyaan::sql::sasl;
import std::core::mem;
import std::core::mem::alloc;
import std::core::string;
import std::hash::md5;
import std::io;
import std::time;

faultdef PG_ERROR, AUTH_FAILED, PROTOCOL_ERROR, CONN_CLOSED, BUSY;

// ---------------------------------------------------------------------------  
// Message writer  
// ---------------------------------------------------------------------------  

struct MsgWriter
{
    char[] buf;
    usz len;
    Allocator alloc;
}

fn void MsgWriter.init(&w, Allocator a, usz cap = 1024)
{
    w.alloc = a;
    w.buf = alloc::new_array(a, char, (sz)cap);
    w.len = 0;
}

/** Only needed when w.alloc is the heap; tmem needs no free. */
fn void MsgWriter.free(&w) => alloc::free(w.alloc, w.buf.ptr);

fn void MsgWriter.grow(&w, usz need)
{
    if (w.len + need <= w.buf.len) return;
    usz cap = w.buf.len * 2;
    while (cap < w.len + need) cap *= 2;
    char[] nb = alloc::new_array(w.alloc, char, (sz)cap);
    nb[..w.len - 1] = w.buf[..w.len - 1];
    alloc::free(w.alloc, w.buf.ptr);
    w.buf = nb;
}

fn void MsgWriter.byte(&w, char c)
{
    w.grow(1);
    w.buf[w.len++] = c;
}

fn void MsgWriter.i16(&w, int v)
{
    w.grow(2);
    w.buf[w.len++] = (char)(v >> 8);
    w.buf[w.len++] = (char)v;
}

fn void MsgWriter.i32(&w, int v)
{
    w.grow(4);
    w.buf[w.len++] = (char)(v >> 24);
    w.buf[w.len++] = (char)(v >> 16);
    w.buf[w.len++] = (char)(v >> 8);
    w.buf[w.len++] = (char)v;
}

fn void MsgWriter.bytes(&w, char[] b)
{
    w.grow(b.len);
    w.buf[w.len : b.len] = b[..];
    w.len += b.len;
}

fn void MsgWriter.cstr(&w, String s)
{
    w.bytes(s);
    w.byte(0);
}

/** Sends one message: type byte + i32 length + payload, in a single write. */
fn void? send_msg(tcp::Conn* c, char type, MsgWriter* payload)
{
    int len = (int)payload.len + 4;
    char[] msg = alloc::new_array(tmem, char, (sz)(5 + payload.len));
    msg[0] = type;
    msg[1] = (char)(len >> 24);
    msg[2] = (char)(len >> 16);
    msg[3] = (char)(len >> 8);
    msg[4] = (char)len;
    if (payload.len) msg[5..] = payload.buf[..payload.len - 1];
    c.write(msg)!;
}

// ---------------------------------------------------------------------------  
// Message reader  
// ---------------------------------------------------------------------------  

struct Msg
{
    char type;
    char[] body;
    usz pos;
}

fn int Msg.i32(&m)
{
    int v = (int)m.body[m.pos] << 24 | (int)m.body[m.pos + 1] << 16 |
    (int)m.body[m.pos + 2] << 8 | (int)m.body[m.pos + 3];
    m.pos += 4;
    return v;
}

fn int Msg.i16(&m)
{
    int v = (int)m.body[m.pos] << 8 | (int)m.body[m.pos + 1];
    m.pos += 2;
    return v;
}

fn char Msg.byte(&m) => m.body[m.pos++];

fn String Msg.cstr(&m)
{
    usz start = m.pos;
    while (m.pos < m.body.len && m.body[m.pos] != 0) m.pos++;
    String s = (String)m.body[start : m.pos - start];
    m.pos++;
    return s;
}

fn char[] Msg.bytes(&m, usz n)
{
    char[] b = m.body[m.pos : n];
    m.pos += n;
    return b;
}

fn void? read_full(tcp::Conn* c, char[] buf)
{
    usz off = 0;
    while (off < buf.len)
    {
        sz n = c.read(buf[off..])!;
        if (n == 0) return CONN_CLOSED~;
        off += (usz)n;
    }
}

/** Reads one message; body allocated from `a`. */
fn Msg? read_msg(tcp::Conn* c, Allocator a)
{
    char[5] hdr;
    read_full(c, &hdr)!;
    int len = (int)hdr[1] << 24 | (int)hdr[2] << 16 | (int)hdr[3] << 8 | (int)hdr[4];
    if (len < 4 || len > 1 << 30) return PROTOCOL_ERROR~;
    Msg m = { .type = hdr[0], .pos = 0 };
    m.body = alloc::new_array(a, char, (sz)(len - 4));
    read_full(c, m.body)!;
    return m;
}

// ---------------------------------------------------------------------------  
// ErrorResponse / NoticeResponse  
// ---------------------------------------------------------------------------  

/** Extracts the 'M' (message) field from an 'E'/'N' body. */
fn String server_error(Msg* m)
{
    String msg = "postgres error";
    while (m.pos < m.body.len)
    {
        char code = m.byte();
        if (code == 0) break;
        String v = m.cstr();
        if (code == 'M') msg = v;
    }
    return msg;
}

// ---------------------------------------------------------------------------  
// Connection  
// ---------------------------------------------------------------------------  

struct PgConn
{
    tcp::Conn conn;
    int pid;
    int secret;
    bool busy;
    bool dead;
}

fn String md5_hex(String a, char[] b, Allocator alloc)
{
    char[] stage = alloc::new_array(alloc, char, (sz)(a.len + b.len));
    stage[..a.len - 1] = a[..];
    stage[a.len..] = b[..];
    char[16] digest = md5::hash(stage);
    alloc::free(alloc, stage.ptr);
    char[] hex = alloc::new_array(alloc, char, 32);
    for (int i = 0; i < 16; i++)
    {
        hex[i * 2] = "0123456789abcdef"[(digest[i] >> 4) & 0xF];
        hex[i * 2 + 1] = "0123456789abcdef"[digest[i] & 0xF];
    }
    return (String)hex;
}

fn void? send_password(PgConn* pg, String pass)
{
    MsgWriter w;
    w.init(tmem);
    w.cstr(pass);
    send_msg(&pg.conn, 'p', &w)!;
}

fn void? auth_loop(PgConn* pg, String user, String pass)
{
    while (true)
    {
        Msg m = read_msg(&pg.conn, tmem)!;
        switch (m.type)
        {
            case 'R':
                int kind = m.i32();
                switch (kind)
                {
                    case 0: continue;  // AuthenticationOk  
                    case 3:  // cleartext  
                    send_password(pg, pass)!;
                    case 5:  // MD5  
                    char[] salt = m.bytes(4);
                    String inner = md5_hex(pass, user, tmem);
                    String outer = md5_hex(inner, salt, tmem);
                    send_password(pg, string::tformat("md5%s", outer))!;
                    case 10:  // SASL  
                    sasl::handshake(pg, pass, m.body[m.pos..])!;
                    default:
                        return AUTH_FAILED~;
                }
            case 'S':  // ParameterStatus  
            case 'K':  // BackendKeyData  
            pg.pid = m.i32();
            pg.secret = m.i32();
            case 'Z':  // ReadyForQuery  
            return;
            case 'E':
                io::eprintfn("pg: %s", server_error(&m));
                return PG_ERROR~;
            case 'N':  // NoticeResponse  
            default:
                return PROTOCOL_ERROR~;
        }
    }
}

fn PgConn*? connect(String addr, String user, String pass, String db, Duration timeout = (Duration)0)
{
    tcp::Conn? maybe = tcp::dial(addr, timeout);
    if (catch maybe) return CONN_CLOSED~;
    tcp::Conn c = maybe;
    if ((long)timeout > 0) c.set_deadline(tcp::deadline_after(timeout));

    PgConn* pg = mem::new(PgConn, { .conn = c });
    @pool()
    {
        MsgWriter w;
        w.init(tmem);
        w.i32(196608);  // protocol 3.0  
        w.cstr("user");
        w.cstr(user);
        w.cstr("database");
        w.cstr(db);
        w.byte(0);

        char[] msg = alloc::new_array(tmem, char, (sz)(4 + w.len));
        int len = (int)w.len + 4;
        msg[0] = (char)(len >> 24);
        msg[1] = (char)(len >> 16);
        msg[2] = (char)(len >> 8);
        msg[3] = (char)len;
        msg[4..] = w.buf[..w.len - 1];
        c.write(msg)!;

        auth_loop(pg, user, pass)!;
    };
    c.set_deadline(0);
    return pg;
}

fn void PgConn.close(&pg)
{
    if (pg.dead) return;
    pg.dead = true;
    MsgWriter w;
    w.init(tmem);
    (void)send_msg(&pg.conn, 'X', &w);  // Terminate; ignore failure  
    (void)pg.conn.close();
    mem::free(pg);
}

// ---------------------------------------------------------------------------  
// query stuff  
// ---------------------------------------------------------------------------  

struct PgRows
{
    PgConn* pg;
    String[] cols;
    Msg cur;
    bool has_row;
    bool done;
    String err;
    Allocator alloc;
    DynamicArenaAllocator arena;
}

fn void? drain_until_ready(PgConn* pg, Allocator a)
{
    while (true)
    {
        Msg m = read_msg(&pg.conn, a)!;
        if (m.type == 'Z') return;
    }
}

fn PgRows*? PgConn.query(&pg, String sql)
{
    if (pg.dead) return CONN_CLOSED~;
    if (pg.busy) return BUSY~;
    pg.busy = true;

    MsgWriter w;
    w.init(tmem);
    w.cstr(sql);
    if (catch err = send_msg(&pg.conn, 'Q', &w))
    {
        pg.busy = false;
        pg.dead = true;
        return err~;
    }

    PgRows* r = mem::new(PgRows, { .pg = pg });
    r.arena.init(mem, 32 * 1024);
    r.alloc = &r.arena;

    while (true)
    {
        Msg m = read_msg(&pg.conn, r.alloc)!;
        switch (m.type)
        {
            case 'T':
                int n = m.i16();
                r.cols = alloc::new_array(r.alloc, String, (sz)n);
                for (int i = 0; i < n; i++)
                {
                    r.cols[i] = m.cstr().copy(r.alloc);
                    m.i32(); m.i16(); m.i32(); m.i16(); m.i32(); m.i16();
                }
                return r;
            case 'C':  // no rows (INSERT/UPDATE/...)  
            r.done = true;
            pg.busy = false;
            drain_until_ready(pg, r.alloc)!;
            return r;
            case 'E':
                r.err = server_error(&m);
                drain_until_ready(pg, r.alloc)!;
                r.done = true;
                pg.busy = false;
                return r;
            case 'Z':
                r.done = true;
                pg.busy = false;
                return r;
            default:
        }
    }
}

fn bool PgRows.next(&r)
{
    if (r.done) return false;
    while (true)
    {
        Msg m = read_msg(&r.pg.conn, r.alloc)!!;
        switch (m.type)
        {
            case 'D':
                r.cur = m;
                r.has_row = true;
                return true;
            case 'C':
            case 'N':
            case 'E':
                r.err = server_error(&m);
                r.done = true;
                r.pg.busy = false;
                return false;
            case 'Z':
                r.done = true;
                r.pg.busy = false;
                return false;
            default:
        }
    }
}

/** Column i as String (text format). Null columns return "". */
fn String PgRows.col(&r, int i)
{
    r.cur.pos = 0;
    int fields = r.cur.i16();
    for (int f = 0; f < fields; f++)
    {
        int len = r.cur.i32();
        if (len < 0)
        {
            if (f == i) return "";
            continue;
        }
        char[] b = r.cur.bytes((usz)len);
        if (f == i) return (String)b;
    }
    return "";
}

fn void PgRows.close(&r)
{
    if (!r.done)
    {
        (void)drain_until_ready(r.pg, tmem);
        r.pg.busy = false;
    }
    r.arena.free();
    mem::free(r);
}
