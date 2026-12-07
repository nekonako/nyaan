import nyaan::net::http;
import std::io;
import std::encoding::json;
import nyaan::sql::db;
import nyaan::sql::pg;
import nyaan::goroutine;
import std::time;

struct RequestPayload
{
    String key;
    String value;
}

struct ApiResponse
{
    String status;
    String message;
    String method;
    RequestPayload* data;
}

fn void home(http::ResponseWriter* w, http::Request* r)
{
    http::write_text(w, 200, "hello world\n");
}

fn void api(http::ResponseWriter* w, http::Request* r)
{
    char[]? body = r.read_body(1024 * 1024);
    if (catch body) return;
    io::ByteReader reader = io::wrap_bytes(body);
    RequestPayload* p = json::unmarshal(r.alloc, &reader, RequestPayload*) ?? null;

    ApiResponse resp = { .status = "ok", .message = "success", .method = r.method, .data = p };
    http::write_json(w, 200, json::marshal(r.alloc, resp));
}

fn void main()
{

    db::Db* pool = db::open("127.0.0.1:5432", "postgres", "postgres", "postgres")!!;
    pg::PgConn* c = pool.get()!!;
    pg::PgRows* r = c.query("SELECT * from test")!!;
    while (r.next())
    {
        io::eprintfn("fkdf");
        io::printfn("id=%s", r.col(0));
    }

    http::get("/", &home);
    http::post("/api", &api);
    fault err = @catch(http::listen_and_serve("127.0.0.1:8080"));
    if (fault){
        io::eprintfn("server error: %s", err);
    }
}
