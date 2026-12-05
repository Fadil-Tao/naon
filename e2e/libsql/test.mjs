import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { createClient, LibsqlError } from "@libsql/client";
import { drizzle } from "drizzle-orm/libsql";
import { sqliteTable, integer, text } from "drizzle-orm/sqlite-core";
import { eq } from "drizzle-orm";

const host = process.env.NAON_HOST ?? "http://localhost:8080";
const admin = process.env.NAON_TOKEN ?? "naon-dev";
const name = `e2e${Date.now().toString(36)}`;

function urlFor(db, branch = "main") {
  const u = new URL(host);
  u.hostname = `${branch === "main" ? "" : `${branch}--`}${db}.${u.hostname}`;
  return u.toString();
}

async function api(path, body, method = "POST", want = 201) {
  const resp = await fetch(new URL(path, host), {
    method,
    headers: { "content-type": "application/json", authorization: `Bearer ${admin}` },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await resp.text();
  assert.equal(resp.status, want, text);
  return JSON.parse(text);
}

let db;
let token;

before(async () => {
  ({ token } = await api("/v1/databases", { name }));
  assert.match(token, /^naon_/);
  db = createClient({ url: urlFor(name), authToken: token });
  await db.executeMultiple(`
    CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, avatar BLOB);
    CREATE TABLE wallet(user TEXT PRIMARY KEY, coins INTEGER NOT NULL);
  `);
});

after(async () => {
  db.close();
  await api(`/v1/databases/${name}`, undefined, "DELETE", 200);
});

test("execute returns rows, columns, types, affected rows and rowid", async () => {
  const ins = await db.execute({ sql: "INSERT INTO users(name, avatar) VALUES (?, ?)", args: ["ana", new Uint8Array([1, 2, 3])] });
  assert.equal(ins.rowsAffected, 1);
  assert.equal(ins.lastInsertRowid, 1n);

  const named = await db.execute({ sql: "INSERT INTO users(name) VALUES (:name)", args: { name: "budi" } });
  assert.equal(named.lastInsertRowid, 2n);

  const rs = await db.execute("SELECT id, name, avatar FROM users ORDER BY id");
  assert.deepEqual(rs.columns, ["id", "name", "avatar"]);
  assert.deepEqual(rs.columnTypes, ["INTEGER", "TEXT", "BLOB"]);
  assert.equal(rs.rows.length, 2);
  assert.equal(rs.rows[0].name, "ana");
  assert.deepEqual(new Uint8Array(rs.rows[0].avatar), new Uint8Array([1, 2, 3]));
  assert.equal(rs.rows[1].avatar, null);
  assert.equal(rs.rowsAffected, 0);
});

test("constraint errors carry SQLITE_CONSTRAINT", async () => {
  await assert.rejects(
    db.execute({ sql: "INSERT INTO users(name) VALUES (?)", args: ["ana"] }),
    (e) => e instanceof LibsqlError && e.code === "SQLITE_CONSTRAINT" && /UNIQUE/.test(e.message),
  );
});

test("batch is all or nothing", async () => {
  const ok = await db.batch([
    { sql: "INSERT INTO wallet VALUES (?, ?)", args: ["ana", 50] },
    { sql: "INSERT INTO wallet VALUES (?, ?)", args: ["budi", 5] },
    "SELECT count(*) AS n FROM wallet",
  ], "write");
  assert.equal(ok.length, 3);
  assert.equal(ok[2].rows[0].n, 2);

  await assert.rejects(db.batch([
    { sql: "INSERT INTO wallet VALUES (?, ?)", args: ["cici", 1] },
    { sql: "INSERT INTO wallet VALUES (?, ?)", args: ["ana", 1] },
  ], "write"));
  const rs = await db.execute("SELECT count(*) AS n FROM wallet");
  assert.equal(rs.rows[0].n, 2, "failed batch must not leave cici behind");
});

test("interactive transaction commits with app logic in between", async () => {
  const tx = await db.transaction("write");
  try {
    const rs = await tx.execute({ sql: "SELECT coins FROM wallet WHERE user = ?", args: ["ana"] });
    assert.ok(rs.rows[0].coins >= 10);
    await tx.execute({ sql: "UPDATE wallet SET coins = coins - 10 WHERE user = ?", args: ["ana"] });
    await tx.execute({ sql: "UPDATE wallet SET coins = coins + 10 WHERE user = ?", args: ["budi"] });
    await tx.commit();
  } finally {
    tx.close();
  }
  const rs = await db.execute("SELECT user, coins FROM wallet ORDER BY user");
  assert.deepEqual(rs.rows.map((r) => [r.user, r.coins]), [["ana", 40], ["budi", 15]]);
});

test("interactive transaction rolls back", async () => {
  const tx = await db.transaction("write");
  await tx.execute("UPDATE wallet SET coins = 0");
  await tx.rollback();
  tx.close();
  const rs = await db.execute("SELECT sum(coins) AS total FROM wallet");
  assert.equal(rs.rows[0].total, 55);
});

test("read transaction works on plain SQLite", async () => {
  const tx = await db.transaction("read");
  const rs = await tx.execute("SELECT count(*) AS n FROM users");
  assert.equal(rs.rows[0].n, 2);
  await tx.commit();
  tx.close();
});

test("branches are separate databases behind their own URL", async () => {
  await api(`/v1/databases/${name}/branches`, { name: "preview" });
  const preview = createClient({ url: urlFor(name, "preview"), authToken: token });
  await preview.execute({ sql: "INSERT INTO users(name) VALUES (?)", args: ["cici"] });
  const onPreview = await preview.execute("SELECT count(*) AS n FROM users");
  const onMain = await db.execute("SELECT count(*) AS n FROM users");
  assert.equal(onPreview.rows[0].n, 3);
  assert.equal(onMain.rows[0].n, 2);
  preview.close();
});

test("unknown database is a clear error", async () => {
  const ghost = createClient({ url: urlFor("ghost-db-404"), authToken: admin });
  await assert.rejects(ghost.execute("SELECT 1"), /unknown database/);
  ghost.close();
});

test("a wrong or missing token is rejected", async () => {
  for (const authToken of [undefined, "naon_wrong"]) {
    const c = createClient({ url: urlFor(name), authToken });
    await assert.rejects(c.execute("SELECT 1"), (e) => e instanceof LibsqlError && e.code === "UNAUTHORIZED");
    c.close();
  }
});

test("a dropped database is gone and its token stops working", async () => {
  const doomed = `${name}x`;
  const { token: t } = await api("/v1/databases", { name: doomed });
  const c = createClient({ url: urlFor(doomed), authToken: t });
  await c.execute("CREATE TABLE t(x)");
  await api(`/v1/databases/${doomed}`, undefined, "DELETE", 200);
  await assert.rejects(c.execute("SELECT 1"), (e) => e instanceof LibsqlError && e.code === "UNAUTHORIZED");
  c.close();
  await api(`/v1/databases/${doomed}`, undefined, "DELETE", 404);
});

test("drizzle works on top of the client", async () => {
  const users = sqliteTable("users", {
    id: integer("id").primaryKey(),
    name: text("name").notNull(),
  });
  const orm = drizzle(db);
  const [dodi] = await orm.insert(users).values({ name: "dodi" }).returning();
  assert.equal(dodi.name, "dodi");
  await orm.update(users).set({ name: "DODI" }).where(eq(users.id, dodi.id));
  const found = await orm.select().from(users).where(eq(users.id, dodi.id));
  assert.deepEqual(found, [{ id: dodi.id, name: "DODI" }]);

  await assert.rejects(orm.transaction(async (tx) => {
    await tx.insert(users).values({ name: "eka" });
    throw new Error("abort");
  }), /abort/);
  const eka = await orm.select().from(users).where(eq(users.name, "eka"));
  assert.deepEqual(eka, []);
});
