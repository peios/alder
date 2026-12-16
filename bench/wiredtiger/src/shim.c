/*
 * Flat C entry points over WiredTiger's method tables, so the Rust side
 * never mirrors struct layouts. Every function returns a WiredTiger code.
 * Pointers handed out for keys and values stay valid only until the next
 * operation on the same cursor; Rust copies them immediately.
 */
#include <stdint.h>
#include <stddef.h>
#include <wiredtiger.h>

/* The Rust side hardcodes these. */
_Static_assert(WT_ROLLBACK == -31800, "WT_ROLLBACK changed");
_Static_assert(WT_NOTFOUND == -31803, "WT_NOTFOUND changed");

int wtb_open(const char *home, const char *config, WT_CONNECTION **out)
{
	*out = NULL;
	return wiredtiger_open(home, NULL, config, out);
}

int wtb_close(WT_CONNECTION *conn)
{
	return conn->close(conn, NULL);
}

int wtb_create(WT_CONNECTION *conn, const char *uri, const char *config)
{
	WT_SESSION *s;
	int r, t;

	if ((r = conn->open_session(conn, NULL, NULL, &s)) != 0)
		return r;
	r = s->create(s, uri, config);
	t = s->close(s, NULL);
	return r != 0 ? r : t;
}

/* A session with one cursor on uri. Both close with the connection. */
int wtb_session(WT_CONNECTION *conn, const char *uri, WT_SESSION **s, WT_CURSOR **c)
{
	int r;

	*s = NULL;
	*c = NULL;
	if ((r = conn->open_session(conn, NULL, "isolation=snapshot", s)) != 0)
		return r;
	if ((r = (*s)->open_cursor(*s, uri, NULL, NULL, c)) != 0) {
		(void)(*s)->close(*s, NULL);
		*s = NULL;
	}
	return r;
}

int wtb_begin(WT_SESSION *s)
{
	return s->begin_transaction(s, "isolation=snapshot");
}

int wtb_commit(WT_SESSION *s, int durable)
{
	return s->commit_transaction(s, durable ? "sync=on" : "sync=off");
}

int wtb_rollback(WT_SESSION *s)
{
	return s->rollback_transaction(s, NULL);
}

int wtb_reset(WT_CURSOR *c)
{
	return c->reset(c);
}

static void item(WT_ITEM *it, const void *data, size_t size)
{
	it->data = data;
	it->size = size;
}

int wtb_get(WT_CURSOR *c, const void *k, size_t kn, const void **v, size_t *vn)
{
	WT_ITEM key, value;
	int r;

	item(&key, k, kn);
	c->set_key(c, &key);
	if ((r = c->search(c)) != 0 || (r = c->get_value(c, &value)) != 0)
		return r;
	*v = value.data;
	*vn = value.size;
	return 0;
}

int wtb_put(WT_CURSOR *c, const void *k, size_t kn, const void *v, size_t vn)
{
	WT_ITEM key, value;

	item(&key, k, kn);
	item(&value, v, vn);
	c->set_key(c, &key);
	c->set_value(c, &value);
	return c->insert(c);
}

/* The cursor's default overwrite=true makes a missing key succeed. */
int wtb_remove(WT_CURSOR *c, const void *k, size_t kn)
{
	WT_ITEM key;

	item(&key, k, kn);
	c->set_key(c, &key);
	return c->remove(c);
}

/* Position on the first key >= k, or the first key when kn is zero. */
int wtb_seek(WT_CURSOR *c, const void *k, size_t kn)
{
	WT_ITEM key;
	int exact, r;

	if (kn == 0) {
		if ((r = c->reset(c)) != 0)
			return r;
		return c->next(c);
	}
	item(&key, k, kn);
	c->set_key(c, &key);
	if ((r = c->search_near(c, &exact)) != 0)
		return r;
	return exact < 0 ? c->next(c) : 0;
}

int wtb_next(WT_CURSOR *c)
{
	return c->next(c);
}

/* The current row. v may be NULL to skip the value. */
int wtb_current(WT_CURSOR *c, const void **k, size_t *kn, const void **v, size_t *vn)
{
	WT_ITEM key, value;
	int r;

	if ((r = c->get_key(c, &key)) != 0)
		return r;
	*k = key.data;
	*kn = key.size;
	if (v == NULL)
		return 0;
	if ((r = c->get_value(c, &value)) != 0)
		return r;
	*v = value.data;
	*vn = value.size;
	return 0;
}

int wtb_log_flush(WT_SESSION *s)
{
	return s->log_flush(s, "sync=on");
}

int wtb_checkpoint(WT_SESSION *s)
{
	return s->checkpoint(s, NULL);
}

int wtb_compact(WT_SESSION *s, const char *uri)
{
	return s->compact(s, uri, NULL);
}

/* Connection-wide count of log syncs; needs statistics enabled. */
int wtb_log_syncs(WT_SESSION *s, int64_t *out)
{
	WT_CURSOR *c;
	const char *desc, *pvalue;
	int r, t;

	if ((r = s->open_cursor(s, "statistics:", NULL, NULL, &c)) != 0)
		return r;
	c->set_key(c, WT_STAT_CONN_LOG_SYNC);
	if ((r = c->search(c)) == 0)
		r = c->get_value(c, &desc, &pvalue, out);
	t = c->close(c);
	return r != 0 ? r : t;
}
