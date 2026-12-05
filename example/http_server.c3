import nyaan::net::http;
import std::io;
import std::encoding::json;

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
    http::get("/", &home);
    http::post("/api", &api);
    fault err = @catch(http::listen_and_serve("127.0.0.:8080"));
    if (fault){
        io::eprintfn("server error: %s", err);
    }
}
