/**  
 * @module nyaan::sql::sasl  
 * @description SCRAM-SHA-256 client (RFC 5802 / RFC 7677) for pgwire auth kind 10.  
 *
 * `mechanisms` is the NUL-separated list from AuthenticationSASL  
 * ("SCRAM-SHA-256\0SCRAM-SHA-256-PLUS\0\0"). We always pick SCRAM-SHA-256  
 * since there is no TLS channel binding.  
 */
module nyaan::sql::sasl @feat(LINUX, X86_64);

import nyaan::sql::pg;
import nyaan::net::tcp;
import std::hash::sha256;
import std::encoding::base64;
import std::core::mem;
import std::core::string;
import std::io;
import libc;

extern fn sz getrandom(void* buf, usz len, CUInt flags);

faultdef SASL_FAILED, SASL_BAD_SERVER;

// ---------------------------------------------------------------------------  
// Handshake  
// ---------------------------------------------------------------------------  

/**  
 * Runs SCRAM-SHA-256 after AuthenticationSASL (kind 10).  
 * Consumes the kind-11 and kind-12 messages; the caller continues its auth  
 * loop expecting 'R' kind 0 then 'Z'.  
 */
fn void? handshake(pg::PgConn* pg, String pass, char[] mechanisms)
{
    // --- verify SCRAM-SHA-256 is offered ---  
    bool offered = false;
    usz i = 0;
    while (i < mechanisms.len)
    {
        usz start = i;
        while (i < mechanisms.len && mechanisms[i] != 0) i++;
        if (i > start && ((String)mechanisms[start : i - start]) == "SCRAM-SHA-256") offered = true;
        i++;
    }
    if (!offered) return SASL_FAILED~;

    // --- client-first-message ---  
    char[18] raw_nonce;
    random_bytes(raw_nonce[..])!;
    String cnonce = base64::tencode(raw_nonce[..]);

    String cf_bare = string::tformat("n=,r=%s", cnonce);
    String client_first = string::tformat("n,,%s", cf_bare);

    pg::MsgWriter w;
    w.init(tmem);
    w.cstr("SCRAM-SHA-256");
    w.i32((int)client_first.len);
    w.bytes(client_first);
    pg::send_msg(&pg.conn, 'p', &w)!;

    // --- server-first-message: expect 'R' kind 11 ---  
    pg::Msg m = pg::read_msg(&pg.conn, tmem)!;  // tmem: no manual free  
    if (m.type == 'E')
    {
        io::eprintfn("pg: %s", pg::server_error(&m));
        return SASL_FAILED~;
    }
    if (m.type != 'R') return SASL_FAILED~;
    int kind = m.i32();  // read ONCE  
    if (kind != 11) return SASL_FAILED~;
    String server_first = (String)m.body[m.pos..];

    String snonce = attr(server_first, 'r');
    String ssalt = attr(server_first, 's');
    String siter = attr(server_first, 'i');
    if (!snonce.len || !ssalt.len || !siter.len) return SASL_BAD_SERVER~;
    if (snonce.len < cnonce.len || snonce[:cnonce.len] != cnonce) return SASL_BAD_SERVER~;

    char[]? salt_opt = base64::tdecode(ssalt);
    if (catch salt_opt) return SASL_BAD_SERVER~;
    char[] salt_dec = salt_opt;

    int? iters_opt = siter.to_int();
    if (catch iters_opt) return SASL_BAD_SERVER~;
    int iters = iters_opt;
    if (iters <= 0) return SASL_BAD_SERVER~;

    // --- client-final-message ---  
    String cf_wo_proof = string::tformat("c=biws,r=%s", snonce);
    String auth_msg = string::tformat("%s,%s,%s", cf_bare, server_first, cf_wo_proof);

    char[32] salted;
    sha256::pbkdf2(pass, salt_dec, iters, salted[..]);

    char[32] client_key = sha256::hmac(&salted, "Client Key");
    char[32] stored_key = sha256::hash(client_key[..]);
    char[32] client_sig = sha256::hmac(&stored_key, auth_msg);

    char[32] proof;
    for (int j = 0; j < 32; j++) proof[j] = client_key[j] ^ client_sig[j];

    char[32] server_key = sha256::hmac(&salted, "Server Key");
    char[32] server_sig = sha256::hmac(&server_key, auth_msg);

    String client_final = string::tformat("%s,p=%s", cf_wo_proof, base64::tencode(proof[..]));
    w.len = 0;
    w.bytes(client_final);
    pg::send_msg(&pg.conn, 'p', &w)!;

    // --- server-final-message: expect 'R' kind 12 ---  
    pg::Msg m2 = pg::read_msg(&pg.conn, tmem)!;
    if (m2.type == 'E')
    {
        io::eprintfn("pg: %s", pg::server_error(&m2));
        return pg::AUTH_FAILED~;
    }
    if (m2.type != 'R') return SASL_FAILED~;
    if (m2.i32() != 12) return SASL_FAILED~;
    String server_final = (String)m2.body[m2.pos..];

    String vsig = attr(server_final, 'v');
    char[]? sig_opt = base64::tdecode(vsig);
    if (catch sig_opt) return SASL_BAD_SERVER~;
    char[] sig = sig_opt;
    if (sig.len != 32) return SASL_BAD_SERVER~;
    for (int j = 0; j < 32; j++)
    {
        if (sig[j] != server_sig[j]) return SASL_BAD_SERVER~;
    }
}

// ---------------------------------------------------------------------------  
// Helpers  
// ---------------------------------------------------------------------------  

fn void? random_bytes(char[] out) @private
{
    usz off = 0;
    while (off < out.len)
    {
        sz n = getrandom(out.ptr + off, out.len - off, 0);
        if (n < 0)
        {
            if ((int)libc::errno() == 4) continue;  // EINTR  
            return SASL_FAILED~;
        }
        off += (usz)n;
    }
}

/** Finds "k=value" in a comma-separated SCRAM attribute list. */
fn String attr(String msg, char key) @private
{
    usz i = 0;
    while (i + 1 < msg.len)
    {
        if (msg[i] == key && msg[i + 1] == '=')
        {
            usz start = i + 2;
            usz end = start;
            while (end < msg.len && msg[end] != ',') end++;
            return msg[start : end - start];
        }
        while (i < msg.len && msg[i] != ',') i++;
        i++;
    }
    return "";
}
