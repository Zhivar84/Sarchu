BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS state (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), generation INTEGER NOT NULL
);
INSERT OR IGNORE INTO state VALUES(1,0);

CREATE TABLE IF NOT EXISTS documents (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  url TEXT NOT NULL UNIQUE,
  title TEXT NOT NULL,
  lang TEXT NOT NULL,
  kind TEXT NOT NULL,
  level TEXT NOT NULL CHECK(level IN ('metadata','abstract','full_text')),
  body TEXT NOT NULL,
  license TEXT NOT NULL,
  fetched_at TEXT,
  published_at TEXT,
  aliases TEXT NOT NULL,
  topics TEXT NOT NULL,
  doi TEXT,
  digest TEXT NOT NULL,
  revision INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS by_doi ON documents(doi) WHERE doi IS NOT NULL;
CREATE TABLE IF NOT EXISTS tombstones (url TEXT PRIMARY KEY, deleted_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS topics (
  doc INTEGER REFERENCES documents ON DELETE CASCADE,
  topic TEXT NOT NULL,
  PRIMARY KEY(doc,topic)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS by_topic ON topics(topic,doc);
CREATE TABLE IF NOT EXISTS search_rows (
  id INTEGER PRIMARY KEY REFERENCES documents ON DELETE CASCADE,
  title TEXT NOT NULL, aliases TEXT NOT NULL, headings TEXT NOT NULL, body TEXT NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
  title,aliases,headings,body,content='search_rows',content_rowid='id',
  tokenize='unicode61 remove_diacritics 2'
);
CREATE TRIGGER IF NOT EXISTS index_insert AFTER INSERT ON search_rows BEGIN
  INSERT INTO fts(rowid,title,aliases,headings,body)
  VALUES(new.id,new.title,new.aliases,new.headings,new.body);
  UPDATE state SET generation=generation+1;
END;
CREATE TRIGGER IF NOT EXISTS index_delete AFTER DELETE ON search_rows BEGIN
  INSERT INTO fts(fts,rowid,title,aliases,headings,body)
  VALUES('delete',old.id,old.title,old.aliases,old.headings,old.body);
  UPDATE state SET generation=generation+1;
END;
PRAGMA user_version=1;
COMMIT;
