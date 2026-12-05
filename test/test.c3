/**
 * Runtime, netpoll and HTTP test suite.
 *
 * Exits with status 1 if any check fails.
 */
module nyaan_test;

import nyaan::goroutine;
import nyaan::goroutine::chan;
import nyaan::goroutine::select;
import nyaan::goroutine::waitgroup;
import nyaan::goroutine::gomutex;
import nyaan::net::tcp;
import nyaan::net::http;
import std::io;
import std::time;
import std::atomic;
import std::thread;
import std::core::string;
import libc;

int passed;
int failed;

fn void check(bool cond, String name)
{
	if (cond)
	{
		passed++;
		io::printfn("  [PASS] %s", name);
		return;
	}
	failed++;
	io::printfn("  [FAIL] %s", name);
}

fn long ms_since(Clock start) => (long)start.mark().to_ms();

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

Atomic{int} counter;
WaitGroup wg;
WaitGroup server_wg;

fn void incr_worker(void* arg)
{
	for (int i = 0; i < 10; i++)
	{
		counter.add(1);
		goroutine::yield();
	}
	wg.done();
}

fn void test_spawn()
{
	io::printfn("spawn/yield");
	counter.store(0);
	wg.add(10_000);
	for (int i = 0; i < 10_000; i++) goroutine::@go(&incr_worker);
	wg.wait();
	check(counter.load() == 100_000, "10000 goroutines x 10 yields");
	// wg.done() runs just before each goroutine returns, so give them a moment.
	for (int i = 0; i < 100 && goroutine::num_goroutine(); i++) goroutine::sleep(time::ms(1));
	check(goroutine::num_goroutine() == 0, "all goroutines exited");
}

struct PingPong
{
	Chan{int} * ping;
	Chan{int} * pong;
	int n;
}

fn void ponger(PingPong* p)
{
	for (int i = 0; i < p.n; i++) p.pong.send(p.ping.recv() + 1);
}

fn void test_unbuffered()
{
	io::printfn("unbuffered channels");
	Chan{int} ping;
	Chan{int} pong;
	PingPong p = {&ping, &pong, 10_000 };
	goroutine::@go(&ponger, &p);
	bool ok = true;
	for (int i = 0; i < p.n; i++)
	{
		ping.send(i);
		if (pong.recv() != i + 1) ok = false;
	}
	check(ok, "10000 round-trips with a plain thread");
	ping.free();
	pong.free();
}

fn void producer(Chan{int} * c)
{
	for (int i = 1; i <= 1000; i++) c.send(i);
	wg.done();
}

fn void closer(Chan{int} * c)
{
	wg.wait();
	c.close();
}

fn void test_buffered_close()
{
	io::printfn("buffered channels and close");
	Chan{int} c;
	c.init(16);
	check(c.cap() == 16, "capacity");
	wg.add(4);
	for (int i = 0; i < 4; i++) goroutine::@go(&producer, &c);
	goroutine::@go(&closer, &c);
	long sum = 0;
	int v;
	while (c.recv_ok(&v)) sum += v;
	check(sum == 4 * 500500, "4 producers, sum after close");
	check(!c.try_recv(&v), "closed and drained");
	c.free();

	Chan{int} u;
	check(u.try_send(1) == false, "try_send without receiver");
	u.free();
}

fn void blocked_receiver(Chan{int} * c)
{
	int v;
	if (!c.recv_ok(&v)) counter.add(1);
	wg.done();
}

fn void test_close_wakes()
{
	io::printfn("close wakes receivers");
	Chan{int} c;
	counter.store(0);
	wg.add(100);
	for (int i = 0; i < 100; i++) goroutine::@go(&blocked_receiver, &c);
	goroutine::sleep(time::ms(20));
	c.close();
	wg.wait();
	check(counter.load() == 100, "100 blocked receivers woke");
	c.free();
}

GoMutex mu;
int plain_counter;

fn void mutex_worker(void* arg)
{
	for (int i = 0; i < 1000; i++)
	{
		mu.lock();
		int x = plain_counter;
		if (i % 100 == 0) goroutine::yield();
		plain_counter = x + 1;
		mu.unlock();
	}
	wg.done();
}

fn void test_mutex()
{
	io::printfn("GoMutex");
	plain_counter = 0;
	wg.add(50);
	for (int i = 0; i < 50; i++) goroutine::@go(&mutex_worker);
	wg.wait();
	check(plain_counter == 50_000, "50 goroutines x 1000 locked increments");
}

fn void sleeper(void* arg)
{
	goroutine::sleep(time::ms(50));
	counter.add(1);
	wg.done();
}

fn void test_sleep()
{
	io::printfn("timers");
	counter.store(0);
	Clock start = clock::now();
	wg.add(1000);
	for (int i = 0; i < 1000; i++) goroutine::@go(&sleeper);
	wg.wait();
	long took = ms_since(start);
	check(counter.load() == 1000 && took >= 50 && took < 500, string::tformat("1000 concurrent 50ms sleeps took %dms", took));
	start = clock::now();
	goroutine::sleep(time::ms(20));
	took = ms_since(start);
	check(took >= 20 && took < 200, "sleep on a plain thread");
}

fn void delayed_send(Chan{int} * c)
{
	goroutine::sleep(time::ms(20));
	c.send(42);
}

fn void test_select()
{
	io::printfn("select");
	Chan{int} a;
	Chan{int} b;
	b.init(1);
	int v;
	bool ok;

	Clock start = clock::now();
	int r = select::wait_timeout(
		{
			select::recv(&a, &v)
	}
	, time::ms(30));
	check(r == -1 && ms_since(start) >= 30, "timeout");

	check(select::poll(
			{
				select::recv(&a, &v), select::recv(&b, &v)
	}
	) == -1, "poll with nothing ready");

	b.send(7);
	r = select::wait(
		{
			select::recv(&a, &v), select::recv(&b, &v, &ok)
	}
	);
	check(r == 1 && v == 7 && ok, "receive from ready channel");

	int out = 9;
	r = select::wait(
		{
			select::recv(&a, &v), select::send(&b, &out)
	}
	);
	check(r == 1 && b.recv() == 9, "send case");

	goroutine::@go(&delayed_send, &a);
	r = select::wait(
		{
			select::recv(&a, &v), select::recv(&b, &v)
	}
	);
	check(r == 0 && v == 42, "blocks until a sender arrives");

	b.close();
	r = select::wait(
		{
			select::recv(&a, &v), select::recv(&b, &v, &ok)
	}
	);
	check(r == 1 && !ok, "closed channel is ready");
	a.free();
	b.free();
}

// ---------------------------------------------------------------------------
// Net
// ---------------------------------------------------------------------------

fn void echo_conn(tcp::Conn* c)
{
	char[4096] buf;
	while (true)
	{
		sz? n = c.read(&buf);
		if (catch n) break;
		if (n == 0) break;
		if (catch c.write(buf[:(usz)n])) break;
	}
	(void)c.close();
	mem::free(c);
}

fn void echo_server(tcp::Listener* l)
{
	while (true)
	{
		tcp::Conn? c = l.accept();
		if (catch c) break;
		goroutine::@go(&echo_conn, mem::new(tcp::Conn, c));
	}
	server_wg.done();
}

String echo_addr;

fn void echo_client(void* arg)
{
	tcp::Conn? c = tcp::dial(echo_addr, time::sec(5));
	if (catch c)
	{
		wg.done();
		return;
	}
	c.set_read_timeout(time::sec(5));
	char[64] msg;
	char[64] got;
	bool ok = true;
	for (int i = 0; i < 100 && ok; i++)
	{
		String s = (String)io::bprintf(&msg, "message %d", i)!!;
		if (catch c.write(s)) ok = false;
		usz n = 0;
		while (ok && n < s.len)
		{
			sz r = c.read(got[n : s.len - n]) ?? 0;
			if (r <= 0) ok = false;
			n += (usz)r;
		}
		if (ok && got[:s.len] != s) ok = false;
	}
	if (ok) counter.add(1);
	(void)c.close();
	wg.done();
}

fn void blocked_reader(tcp::Conn* c)
{
	char[16] buf;
	sz? n = c.read(&buf);
	if (catch err = n)
	{
		if (err == tcp::CLOSED) counter.add(1);
	}
	wg.done();
}

fn void test_net()
{
	io::printfn("net");
	tcp::Listener* l = tcp::listen("127.0.0.1:0")!!;
	echo_addr = string::format(mem, "127.0.0.1:%d", l.port());
	server_wg.add(1);
	goroutine::@go(&echo_server, l);

	counter.store(0);
	wg.add(50);
	for (int i = 0; i < 50; i++) goroutine::@go(&echo_client);
	wg.wait();
	check(counter.load() == 50, "50 concurrent echo clients x 100 messages");

	// Plain-thread client with a read deadline.
	tcp::Conn c = tcp::dial(echo_addr)!!;
	c.set_read_timeout(time::ms(50));
	char[16] buf;
	Clock start = clock::now();
	sz? n = c.read(&buf);
	check(@catch(n) == tcp::TIMEOUT && ms_since(start) >= 50, "read deadline");

	// Closing a connection wakes a goroutine blocked in read.
	c.set_read_timeout((Duration)0);
	counter.store(0);
	wg.add(1);
	goroutine::@go(&blocked_reader, &c);
	goroutine::sleep(time::ms(20));
	(void)c.close();
	wg.wait();
	check(counter.load() == 1, "close wakes a blocked reader");
	check(@catch(c.read(&buf)) == tcp::CLOSED, "read after close returns CLOSED");

	check(!@ok(tcp::dial("127.0.0.1:1")), "dial to a closed port fails");
	check(!@ok(tcp::listen("bad address")), "invalid listen address fails");

	l.close();
	server_wg.wait();
	check(true, "listener close stops accept");
	l.free();
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

fn void h_hello(http::ResponseWriter* w, http::Request* r)
{
	(void)io::fprintf(w, "hello %s q=%s", r.param("name"), r.query("q"));
}

fn void h_echo(http::ResponseWriter* w, http::Request* r)
{
	char[]? body = r.read_body();
	if (catch body)
	{
		http::error(w, "bad body", 400);
		return;
	}
	w.set_header("X-Agent", r.header("user-agent"));
	(void)w.write(body);
}

fn void h_big(http::ResponseWriter* w, http::Request* r)
{
	char[1000] chunk;
	chunk[..] = 'x';
	for (int i = 0; i < 200; i++)(void)w.write(&chunk);
}

fn void h_head(http::ResponseWriter* w, http::Request* r) => w.set_header("X-Head", "1");
fn void h_files_index(http::ResponseWriter* w, http::Request* r) => (void)w.print("index");

fn void h_files(http::ResponseWriter* w, http::Request* r)
{
	(void)io::fprintf(w, "file:%s", r.param("path"));
}

String http_addr;

/** Sends raw bytes (in the given fragments) and reads until the server closes. */
fn String roundtrip(String[] parts)
{
	tcp::Conn c = tcp::dial(http_addr)!!;
	defer (void)c.close();
	c.set_read_timeout(time::sec(5));
	foreach (p : parts)
	{
		(void)c.write(p);
		if (parts.len > 1) goroutine::sleep(time::ms(5));
	}
	DString out;
	out.init(tmem);
	char[4096] buf;
	while (true)
	{
		sz? n = c.read(&buf);
		if (catch n) break;
		if (n == 0) break;
		out.append(buf[:(usz)n]);
	}
	return out.str_view();
}

fn int count(String s, String needle)
{
	int n = 0;
	while (try i = s.index_of(needle))
	{
		n++;
		s = s[i + needle.len..];
	}
	return n;
}

fn void http_server(http::Server* s)
{
	tcp::Listener* l = tcp::listen("127.0.0.1:0")!!;
	http_addr = string::format(mem, "127.0.0.1:%d", l.port());
	wg.done();
	(void)s.serve(l);
	l.free();
}

fn void test_http()
{
	io::printfn("http");
	http::ServeMux* mux = http::new_mux();
	mux.handle("GET /hello/{name}", &h_hello);
	mux.post("/echo", &h_echo);
	mux.get("/big", &h_big);
	mux.handle("/files/{path...}", &h_files);
	mux.handle("/files/{$}", &h_files_index);
	mux.head("/big", &h_head);
	http::Server srv = { .handler = mux, .quiet = true };
	wg.add(1);
	goroutine::@go(&http_server, &srv);
	wg.wait();

	@pool()
	{
		String r = roundtrip(
			{
				"GET /hello/neko?q=a%20b HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 200 OK\r\n") && r.contains("Content-Length: 16\r\n") && r.ends_with("\r\n\r\nhello neko q=a b"), "GET with path and query parameters");

		r = roundtrip(
			{
				"GET /hello/a HTTP/1.1\r\nHost: x\r\n\r\nGET /hello/b HTTP/1.1\r\nHost: x\r\n\r\nGET /hello/c HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(count(r, "HTTP/1.1 200 OK") == 3 && r.contains("hello b"), "keep-alive with pipelined requests");

		r = roundtrip(
			{
				"PO", "ST /echo HTTP/1.1\r\nHo", "st: x\r\ncontent-LENGTH: 5\r\nUser-Agent: t\r\nConnection: close\r\n\r\nhel", "lo"
			}
		);
		check(r.contains("X-Agent: t\r\n") && r.ends_with("\r\n\r\nhello"), "fragmented request, case-insensitive headers");

		r = roundtrip(
			{
				"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
			}
		);
		check(r.ends_with("Content-Length: 11\r\nConnection: close\r\n\r\nhello world"), "chunked request body");

		r = roundtrip(
			{
				"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", "ok"
			}
		);
		check(r.starts_with("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK") && r.ends_with("ok"), "Expect: 100-continue");

		r = roundtrip(
			{
				"GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.contains("Transfer-Encoding: chunked") && r.len > 200_000 && r.ends_with("\r\n0\r\n\r\n"), "200 KB response is streamed chunked");

		r = roundtrip(
			{
				"GET /big HTTP/1.0\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.0 200 OK") && !r.contains("chunked") && r.len > 200_000, "HTTP/1.0 response is close-delimited");

		r = roundtrip(
			{
				"HEAD /hello/x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.contains("Content-Length: 10\r\n") && r.ends_with("\r\n\r\n"), "HEAD has headers but no body");

		r = roundtrip(
			{
				"GET /files/a/b/c.txt HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.ends_with("file:a/b/c.txt"), "{path...} wildcard");

		r = roundtrip(
			{
				"GET /files/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.ends_with("index"), "{$} beats {path...} for the exact path");

		r = roundtrip(
			{
				"HEAD /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.contains("X-Head: 1"), "explicit HEAD route beats the GET fallback");

		r = roundtrip(
			{
				"GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 404"), "unknown path is 404");

		r = roundtrip(
			{
				"DELETE /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 405") && r.contains("Allow: POST"), "wrong method is 405 with Allow");

		r = roundtrip(
			{
				"BAD\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 400"), "malformed request line is 400");

		r = roundtrip(
			{
				"GET / HTTP/1.1\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 400"), "HTTP/1.1 without Host is 400");

		r = roundtrip(
			{
				"GET / HTTP/2.0\r\nHost: x\r\n\r\n"
			}
		);
		check(r.starts_with("HTTP/1.1 505"), "unsupported version is 505");

		DString big;
		big.init(tmem);
		big.append("GET / HTTP/1.1\r\nHost: x\r\nX-Big: ");
		for (int i = 0; i < 20_000; i++) big.append_char('a');
		big.append("\r\n\r\n");
		r = roundtrip(
			{
				big.str_view()
		}
		);
		check(r.starts_with("HTTP/1.1 431"), "oversized header is 431");
	};

	srv.shutdown();
	check(true, "server shutdown");
}

fn void main()
{
	io::printfn("=== nyaan test suite (%d processors) ===", goroutine::max_procs());
	test_spawn();
	test_unbuffered();
	test_buffered_close();
	test_close_wakes();
	test_mutex();
	test_sleep();
	test_select();
	test_net();
	test_http();
	io::printfn("\n=== %d passed, %d failed ===", passed, failed);
	if (failed) libc::exit(1);
}
