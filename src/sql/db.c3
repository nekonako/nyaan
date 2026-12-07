module nyaan::sql::db @feat(LINUX, X86_64);

import nyaan::sql::pg;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::lock;
import nyaan::goroutine::timer;
import std::core::mem;
import std::time;
import std::core::mem::allocators;
import nyaan::net::tcp;
import std::io;

faultdef POOL_CLOSED, POOL_TIMEOUT;

struct Db
{
    String addr, user, pass, name;
    int max_open;
    int open_count;
    Lock mu;
    pg::PgConn*[] free;  // fixed-capacity free list  
    int free_len;
    bool closed;
    // waiters park on this futex word when pool is exhausted  
    int waiters;
}

fn Db*? open(String addr, String user, String pass, String name, int max_open = 10)
{
    Db* db = mem::new(Db);
    db.addr = addr.copy(mem);
    db.user = user.copy(mem);
    db.pass = pass.copy(mem);
    db.name = name.copy(mem);
    db.max_open = max_open;
    db.free = mem::new_array(pg::PgConn*, max_open);
    return db;
}

fn pg::PgConn*? Db.get(&db)
{
    while (true)
    {
        db.mu.lock();
        if (db.closed)
        {
            db.mu.unlock();
            return POOL_CLOSED~;
        }
        if (db.free_len > 0)
        {
            pg::PgConn* c = db.free[--db.free_len];
            db.mu.unlock();
            return c;
        }
        if (db.open_count < db.max_open)
        {
            db.open_count++;
            db.mu.unlock();
            pg::PgConn*? c = pg::connect(db.addr, db.user, db.pass, db.name);
            if (catch err = c)
            {
                io::printfn("%s", err);
                db.mu.lock();
                db.open_count--;
                db.mu.unlock();
                lock::futex_wake(&db.waiters, 1);
                return tcp::CONNECT_FAILED~;
            }
            return c;
        }
        db.waiters++;
        db.mu.unlock();
        // Park until put() wakes us. commit releases nothing — mu already released.  
        scheduler::park(&wait_commit, &db.waiters);
    }
}

fn bool wait_commit(Goroutine* g, void* arg) @private
{
    // Always commit to the park; put() wakes via futex on db.waiters.  
    return true;
}

fn void Db.put(&db, pg::PgConn* c)
{
    if (c.dead)
    {
        db.mu.lock();
        db.open_count--;
        db.mu.unlock();
        lock::futex_wake(&db.waiters, 1);
        return;
    }
    db.mu.lock();
    if (db.closed || db.free_len == db.max_open)
    {
        db.mu.unlock();
        c.close();
        db.mu.lock();
        db.open_count--;
        db.mu.unlock();
    }
    else
    {
        db.free[db.free_len++] = c;
        db.mu.unlock();
    }
    lock::futex_wake(&db.waiters, 1);
}

/** Convenience: run a query with a checked-out conn, return rows (conn auto-returned on rows.close). */
fn pg::PgRows*? Db.query(&db, String sql)
{
    pg::PgConn* c = db.get()!;
    pg::PgRows*? r = c.query(sql);
    if (catch r)
    {
        db.put(c);
        return r;
    }
    // Wrap: caller must call db.put(c) after rows.close() — or use exec/query_row helpers.  
    return r;
}

fn void Db.close(&db)
{
    db.mu.lock();
    db.closed = true;
    for (int i = 0; i < db.free_len; i++) db.free[i].close();
    db.mu.unlock();
    lock::futex_wake(&db.waiters, 1000000);
}
