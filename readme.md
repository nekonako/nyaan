## Nyaan
Another coroutine and http implementation on c3 inspired from Golang.

## Instalation

*Setup your c3 project*

`c3c init hello-world`

`cd hello-world` 

`git clone https://github.com/nekonako/nyaan`

`cd nyaan`

`c3c build nyaan`

after build complete c3c will generate source library file on `out/nyaan.c3l`.
Copy source library to `${C3_PROECT}/lib`

`cp out/nyaan.c3l && ../lib && cd ..`

after that we need configure `project.json` add nyaan as list of dependencies

`project.json`
```json
"dependencies": [ "nyaan" ]
```

### Http server example

```c3
module your_epic_project;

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
    http::get("/", fn void (http::ResponseWriter* w, http::Request* r) {
        http::write_text(w, 200, "hello world\n");
    });

    http::post("/api", &api);

    fault err = @catch(http::listen_and_serve("127.0.0.1:8080"));
    if (err) {
        io::eprintfn("server error: %s", err);
    }
}
```

### Gorotine example

```c3
module your_epic_project;

import nyaan::goroutine;
import std::io;
import std::thread;

fn void main() {
    goroutine::@go(&long_io_process);
    io::printfn("process A");
}

fn void long_io_process() {
    thread::sleep_ms(100);
    io::printfn("process B");
}

```


## Notes
- only compatible with linux x86_64 architecure
