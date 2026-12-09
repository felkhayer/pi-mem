/**
 * Moteur DuckDB de l'extension session-memory.
 *
 * - Base persistante par projet : ~/.pi/agent/session-memory/<cwd-encode>.duckdb
 * - Connexion admin (rw) : ingest delta des sessions JSONL + index FTS (courte durée)
 * - Connexion requête (ro) : sandboxée (READ_ONLY + enable_external_access=false), courte durée
 * - Recherche full-text : fts_main_messages.match_bm25(id, 'requête') (stemming français)
 *
 * Le codage du nom de projet reproduit exactement celui de pi
 * (docs/session-format.md + dist : `--${cwd.replace(/^[/\\]/,"").replace(/[/\\:]/g,"-")}--`).
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { existsSync, mkdirSync, readdirSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { basename, join } from "node:path";
import { parseSessionFile } from "./ingest.ts";

const AGENT_DIR = join(homedir(), ".pi", "agent");
const MEMORY_DIR = join(AGENT_DIR, "session-memory");
const STEMER = "french";
const MAX_ROWS = 200;
const MAX_OUTPUT_CHARS = 16_000;
const MAX_CELL_CHARS = 500;

export function encodeProjectPath(cwd: string): string {
	return `--${cwd.replace(/^[/\\]/, "").replace(/[/\\:]/g, "-")}--`;
}

function msg(e: unknown): string {
	return e instanceof Error ? e.message : String(e);
}

const SCHEMA_STATEMENTS: string[] = [
	`CREATE TABLE IF NOT EXISTS messages (
		id BIGINT NOT NULL,
		session_file VARCHAR NOT NULL,
		ts TIMESTAMPTZ,
		role VARCHAR NOT NULL,
		tool_name VARCHAR,
		model VARCHAR,
		is_error BOOLEAN NOT NULL DEFAULT FALSE,
		content VARCHAR NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS sessions (
		session_file VARCHAR NOT NULL,
		started_at TIMESTAMPTZ,
		ended_at TIMESTAMPTZ,
		n_messages BIGINT,
		first_prompt VARCHAR,
		models VARCHAR
	)`,
	`CREATE TABLE IF NOT EXISTS ingest_state (
		session_file VARCHAR PRIMARY KEY,
		mtime_ms BIGINT NOT NULL
	)`,
];

export interface FreshResult {
	ingested: string[];
	note?: string;
}

export interface QueryResult {
	text: string;
	rowCount: number;
	truncated: boolean;
}

export class MemoryEngine {
	readonly cwd: string;
	readonly sessionsDir: string;
	readonly dbPath: string;
	private ingestLock: Promise<unknown> = Promise.resolve();

	constructor(cwd: string) {
		this.cwd = cwd;
		const enc = encodeProjectPath(cwd);
		this.sessionsDir = join(AGENT_DIR, "sessions", enc);
		this.dbPath = join(MEMORY_DIR, `${enc}.duckdb`);
	}

	// ---------------------------------------------------------------- ingest

	/** Rafraîchit l'index si des fichiers session ont changé (sérialisé, idempotent). */
	async ensureFresh(): Promise<FreshResult> {
		const run = this.ingestLock.then(() => this.doIngest());
		this.ingestLock = run.catch(() => undefined);
		return run;
	}

	private async doIngest(): Promise<FreshResult> {
		if (!existsSync(this.sessionsDir)) {
			return { ingested: [], note: `aucun historique de sessions pour ${this.cwd}` };
		}
		mkdirSync(MEMORY_DIR, { recursive: true });
		const current = process.env.PI_SESSION_FILE ? basename(process.env.PI_SESSION_FILE) : null;
		let files: string[];
		try {
			files = readdirSync(this.sessionsDir).filter((f) => f.endsWith(".jsonl") && f !== current);
		} catch (e) {
			return { ingested: [], note: `lecture du dossier sessions impossible: ${msg(e)}` };
		}

		const instance = await DuckDBInstance.create(this.dbPath);
		const conn = await instance.connect();
		try {
			for (const ddl of SCHEMA_STATEMENTS) await conn.run(ddl);
			await this.ensureFts(conn);

			const state = await this.readState(conn);
			const changed: { file: string; mtime: number }[] = [];
			for (const f of files) {
				const mtime = statSync(join(this.sessionsDir, f)).mtimeMs;
				const prev = state.get(f);
				if (prev === undefined || Math.abs(prev - mtime) > 1) changed.push({ file: f, mtime });
			}
			if (changed.length === 0) return { ingested: [] };

			// 1) Staging : parse JSONL -> table stage (tout VARCHAR/BOOLEAN)
			await conn.run(
				"CREATE OR REPLACE TABLE stage (session_file VARCHAR, ts VARCHAR, role VARCHAR, tool_name VARCHAR, model VARCHAR, is_error BOOLEAN, content VARCHAR)",
			);
			const app = await conn.createAppender("stage");
			let staged = 0;
			for (const { file } of changed) {
				for (const r of parseSessionFile(join(this.sessionsDir, file), file)) {
					app.appendVarchar(r.session_file);
					app.appendVarchar(r.ts);
					app.appendVarchar(r.role);
					app.appendVarchar(r.tool_name ?? "");
					app.appendVarchar(r.model ?? "");
					app.appendBoolean(r.is_error);
					app.appendVarchar(r.content);
					app.endRow();
					staged++;
				}
			}
			app.flushSync();
			app.closeSync();

			// 2) Swap : on remplace les lignes des fichiers modifiés
			await conn.run(
				"DELETE FROM messages WHERE session_file IN (SELECT DISTINCT session_file FROM stage)",
			);
			const base = await this.scalarNumber(conn, "SELECT COALESCE(MAX(id), 0) AS m FROM messages");
			await conn.run(
				`INSERT INTO messages
				 SELECT ${base} + row_number() OVER (), session_file,
				        try_cast(nullif(ts, '') AS TIMESTAMPTZ), role,
				        nullif(tool_name, ''), nullif(model, ''), is_error, content
				 FROM stage`,
			);

			// 3) Table sessions agrégée
			await conn.run(
				`CREATE OR REPLACE TABLE sessions AS
				 SELECT session_file,
				        min(ts) AS started_at,
				        max(ts) AS ended_at,
				        count(*) AS n_messages,
				        substr(arg_min(content, ts) FILTER (WHERE role = 'user'), 1, 300) AS first_prompt,
				        string_agg(DISTINCT model, ',') AS models
				 FROM messages
				 GROUP BY session_file`,
			);

			// 4) Index FTS complet (cheap à cette échelle ; overwrite=1 remplace l'ancien)
			await conn.run(`PRAGMA create_fts_index('messages', 'id', 'content', stemmer = '${STEMER}', overwrite = 1)`);

			// 5) État d'ingest
			const upsert = await conn.prepare("INSERT OR REPLACE INTO ingest_state VALUES (?, ?)");
			for (const { file, mtime } of changed) {
				upsert.bindVarchar(1, file);
				upsert.bindBigInt(2, BigInt(Math.round(mtime)));
				await upsert.run();
			}
			upsert.destroySync();
			await conn.run("DROP TABLE IF EXISTS stage");

			return { ingested: changed.map((c) => c.file), note: staged === 0 ? "aucun message exploitable" : undefined };
		} catch (e) {
			return { ingested: [], note: `erreur d'ingest: ${msg(e)}` };
		} finally {
			try {
				conn.closeSync();
			} catch {
				/* noop */
			}
			try {
				instance.closeSync();
			} catch {
				/* noop */
			}
		}
	}

	private async ensureFts(conn: any): Promise<void> {
		try {
			await conn.run("LOAD fts");
		} catch {
			await conn.run("INSTALL fts");
			await conn.run("LOAD fts");
		}
	}

	private async readState(conn: any): Promise<Map<string, number>> {
		const r = await conn.run("SELECT session_file, mtime_ms FROM ingest_state");
		const objs: any[] = [];
		for (let i = 0; i < r.chunkCount; i++) r.getChunk(i).appendToRowObjects(["session_file", "mtime_ms"], objs);
		const m = new Map<string, number>();
		for (const o of objs) m.set(String(o.session_file), Number(o.mtime_ms));
		return m;
	}

	private async scalarNumber(conn: any, sql: string): Promise<number> {
		const r = await conn.run(sql);
		const objs: any[] = [];
		for (let i = 0; i < r.chunkCount; i++) r.getChunk(i).appendToRowObjects(["m"], objs);
		const v = objs[0]?.m;
		return typeof v === "bigint" ? Number(v) : Number(v ?? 0);
	}

	// ---------------------------------------------------------------- requête

	/** Exécute du SQL lecture seule sur la connexion sandboxée READ_ONLY. */
	async query(sql: string): Promise<QueryResult> {
		const guard = this.guardSql(sql);
		if (guard) return { text: guard, rowCount: 0, truncated: false };
		if (!existsSync(this.dbPath)) {
			return { text: "Base de mémoire vide pour ce projet (aucune session ingérée pour l'instant).", rowCount: 0, truncated: false };
		}

		const instance = await DuckDBInstance.create(this.dbPath, { access_mode: "READ_ONLY" });
		const conn = await instance.connect();
		try {
			// Ordre imposé : LOAD fts AVANT de couper l'accès externe ( autoload coupé sinon )
			await conn.run("LOAD fts");
			await conn.run("SET enable_external_access = false");
			await conn.run("SET autoinstall_known_extensions = false");
			await conn.run("SET autoload_known_extensions = false");

			const stmt = await conn.prepare(sql.trim().replace(/;\s*$/, ""));
			const names = Array.from({ length: stmt.columnCount }, (_, i) => stmt.columnName(i));
			const reader = await stmt.runAndReadAll();
			let rows: any[] = reader.getRowObjectsJS();
			stmt.destroySync();

			let truncated = false;
			if (rows.length > MAX_ROWS) {
				rows = rows.slice(0, MAX_ROWS);
				truncated = true;
			}
			const { text, truncated: textTruncated } = this.formatRows(names, rows);
			return { text: text || "(0 ligne)", rowCount: rows.length, truncated: truncated || textTruncated };
		} catch (e) {
			return { text: `Erreur SQL: ${msg(e)}`, rowCount: 0, truncated: false };
		} finally {
			try {
				conn.closeSync();
			} catch {
				/* noop */
			}
			try {
				instance.closeSync();
			} catch {
				/* noop */
			}
		}
	}

	private guardSql(sql: string): string | null {
		const t = sql.trim();
		if (!t) return "SQL vide.";
		const first = (/^\s*([a-z_]+)/i.exec(t)?.[1] ?? "").toUpperCase();
		const allowed = new Set(["SELECT", "WITH", "EXPLAIN", "DESCRIBE", "DESC", "SHOW", "SUMMARIZE", "FROM", "VALUES", "TABLE"]);
		if (!allowed.has(first)) {
			return `Type d'instruction "${first || "?"}" non autorisé. Lecture seule : ${[...allowed].join(", ")}.`;
		}
		return null;
	}

	private formatRows(names: string[], rows: any[]): { text: string; truncated: boolean } {
		let truncated = false;
		const lines: string[] = [names.join(" | ")];
		for (const r of rows) {
			lines.push(names.map((n) => this.cell(r?.[n])).join(" | "));
		}
		let text = lines.join("\n");
		if (text.length > MAX_OUTPUT_CHARS) {
			text = `${text.slice(0, MAX_OUTPUT_CHARS)}\n…[sortie tronquée — agrège ou limite ta requête]`;
			truncated = true;
		}
		return { text, truncated };
	}

	private cell(v: unknown): string {
		if (v === null || v === undefined) return "";
		let s: string;
		if (typeof v === "bigint") s = v.toString();
		else if (v instanceof Date) s = v.toISOString();
		else if (typeof v === "object") {
			try {
				s = JSON.stringify(v);
			} catch {
				s = String(v);
			}
		} else s = String(v);
		if (s.length > MAX_CELL_CHARS) s = `${s.slice(0, MAX_CELL_CHARS)}…`;
		return s.replace(/\|/g, "\\|").replace(/\r?\n/g, " ⏎ ");
	}

	// ---------------------------------------------------------------- schéma

	async schemaText(): Promise<string> {
		const parts: string[] = [];
		parts.push(
			`# Mémoire des sessions — projet ${this.cwd}
Base DuckDB: ${this.dbPath}
Lecture seule, sandboxée (READ_ONLY + accès externe désactivé). La session courante est exclue de l'ingest.
Recherche full-text: schéma \`fts_main_messages\`, fonction \`match_bm25(id, 'requête')\`, stemming ${STEMER}.
Syntaxe FTS: mots-clés, "phrase exacte", OR, NOT, préfixe* (ex: "keycloak" realm onboarding OR sso).`,
		);

		// Stats live
		const stats = await this.query(
			`SELECT (SELECT count(*) FROM messages) AS messages,
			        (SELECT count(*) FROM sessions) AS sessions,
			        (SELECT max(mtime_ms) FROM ingest_state) AS last_mtime_ms`,
		);
		parts.push(`## État\n${stats.text}`);

		parts.push(
			`## Tables
messages(id BIGINT, session_file VARCHAR, ts TIMESTAMPTZ, role VARCHAR [user|assistant|toolResult], tool_name VARCHAR, model VARCHAR, is_error BOOLEAN, content VARCHAR)
sessions(session_file VARCHAR, started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, n_messages BIGINT, first_prompt VARCHAR, models VARCHAR)
ingest_state(session_file VARCHAR PK, mtime_ms BIGINT)

## Recettes

-- 1) Recherche full-text BM25 (remplace 'keycloak realm' par tes termes).
--    NOTE: l'alias score ne peut pas être filtré dans le même SELECT (effets de bord) -> sous-requête obligatoire.
SELECT session_file, ts, role, round(score, 2) AS score,
       substr(content, greatest(1, strpos(lower(content), 'keycloak') - 80), 200) AS excerpt
FROM (SELECT *, fts_main_messages.match_bm25(id, 'keycloak realm') AS score FROM messages)
WHERE score IS NOT NULL
ORDER BY score DESC
LIMIT 10;

-- 2) Carte d'activité par jour
SELECT time_bucket(INTERVAL 1 DAY, ts) AS jour, count(*) AS messages, count(DISTINCT session_file) AS sessions
FROM messages GROUP BY 1 ORDER BY 1;

-- 3) Profil des sessions
SELECT session_file, started_at, n_messages, models, first_prompt
FROM sessions ORDER BY started_at DESC LIMIT 20;

-- 4) Erreurs d'outils par session
SELECT session_file, tool_name, count(*) AS erreurs
FROM messages WHERE is_error GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10;

-- 5) Modèles utilisés dans le temps
SELECT time_bucket(INTERVAL 1 WEEK, ts) AS semaine, model, count(*) AS n
FROM messages WHERE model IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 3 DESC;

-- 6) Cartographie thématique : termes les plus fréquents (df = fréquence documentaire)
SELECT term, df AS docs FROM fts_main_messages.dict ORDER BY df DESC LIMIT 30;
--    (occurrences brutes : SELECT d.term, count(*) FROM fts_main_messages.terms t JOIN fts_main_messages.dict d USING (termid) GROUP BY 1 ORDER BY 2 DESC)`,
		);
		return parts.join("\n\n");
	}
}
