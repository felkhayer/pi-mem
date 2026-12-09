/**
 * Extension pi "session-memory" : accès SQL lecture seule à l'historique
 * des sessions du projet courant (DuckDB embarqué + extension FTS).
 *
 * Outils exposés :
 * - memory_sql    : exécute du SQL SELECT/WITH/... sur la base ingérée
 * - memory_schema : DDL, statistiques et recettes SQL prêtes à l'emploi
 *
 * L'ingest delta (JSONL -> DuckDB + index FTS) tourne au session_start,
 * puis est re-vérifié (mtimes) à chaque appel d'outil.
 */

import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { MemoryEngine } from "./engine.ts";

const engines = new Map<string, MemoryEngine>();

function engineFor(ctx: ExtensionContext): MemoryEngine {
	let engine = engines.get(ctx.cwd);
	if (!engine) {
		engine = new MemoryEngine(ctx.cwd);
		engines.set(ctx.cwd, engine);
	}
	return engine;
}

export default function sessionMemory(pi: ExtensionAPI) {
	// Pré-chauffe : ingest delta en arrière-plan au démarrage de session.
	pi.on("session_start", async (_event, ctx) => {
		// Ne bloque pas le démarrage : le premier appel d'outil re-vérifie de toute façon.
		void engineFor(ctx).ensureFresh().catch(() => undefined);
	});

	pi.registerTool({
		name: "memory_sql",
		label: "Memory SQL",
		description:
			"Exécute du SQL DuckDB en LECTURE SEULE sur l'historique des sessions du projet courant (tables: messages, sessions, ingest_state; recherche full-text via fts_main_messages.match_bm25). Utilise memory_schema pour le DDL et des recettes SQL.",
		promptSnippet: "SQL lecture seule sur l'historique des sessions du projet (FTS + agrégations)",
		promptGuidelines: [
			"Use memory_sql when the user refers to past decisions, commands or configuration in this project ('on avait dit…', 'la commande qu'on a utilisée…', 'pourquoi avais-je choisi…'), or asks to aggregate/profile the session history. Read-only DuckDB SQL; tables: messages, sessions; full-text search: fts_main_messages.match_bm25(id, 'query').",
			"Use memory_schema before writing a non-trivial memory_sql query, to get exact column names and ready-made query recipes (BM25 search, time buckets, per-session profiles).",
		],
		parameters: Type.Object({
			sql: Type.String({
				description: "Une seule instruction SQL lecture seule (SELECT, WITH, EXPLAIN, DESCRIBE, SHOW, SUMMARIZE…).",
			}),
		}),
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const engine = engineFor(ctx);
			// Rafraîchit l'index si de nouveaux fichiers sessions sont apparus (cheap si rien ne a changé).
			const fresh = await engine.ensureFresh();
			const result = await engine.query(params.sql);
			const prefix = fresh.note ? `[memo: ${fresh.note}] ` : "";
			return {
				content: [{ type: "text", text: `${prefix}${result.text}` }],
				details: { rowCount: result.rowCount, truncated: result.truncated },
			};
		},
	});

	pi.registerTool({
		name: "memory_schema",
		label: "Memory Schema",
		description:
			"Schéma de la base mémoire des sessions du projet : DDL des tables, statistiques (nombre de messages/sessions, fraîcheur) et recettes SQL prêtes à l'emploi (recherche BM25, agrégations temporelles, profils de sessions).",
		promptSnippet: "Schéma + recettes SQL de la mémoire des sessions du projet",
		promptGuidelines: [
			"Use memory_schema to learn the session-memory table schemas and query recipes before composing memory_sql queries.",
		],
		parameters: Type.Object({}),
		async execute(_toolCallId, _params, _signal, _onUpdate, ctx) {
			const engine = engineFor(ctx);
			await engine.ensureFresh().catch(() => undefined);
			const text = await engine.schemaText();
			return { content: [{ type: "text", text }], details: {} };
		},
	});
}
