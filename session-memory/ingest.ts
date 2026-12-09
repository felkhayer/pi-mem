/**
 * Parsing des fichiers de session pi (JSONL) en lignes exploitables.
 * Format : voir docs/session-format.md de pi.
 *
 * Filtres appliqués :
 * - uniquement les entrées type "message"
 * - exclut role "system" (bruit de prompt)
 * - exclut les contextes injectés (environment_details, command-name, ...)
 * - aplatit les blocks de contenu (text + toolCall avec arguments tronqués)
 * - tronque le contenu à 100k caractères par message
 */

import { readFileSync } from "node:fs";

export interface RawMessage {
	session_file: string;
	ts: string;
	role: string;
	tool_name: string | null;
	model: string | null;
	is_error: boolean;
	content: string;
}

const INJECTED =
	/^<(environment_details|command-name|command-message|local-command|user-prompt-submit-hook|task_progress|system-reminder)/i;
const MAX_CONTENT = 100_000;
const MAX_TOOL_ARGS = 1_000;

function blocksToText(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	const parts: string[] = [];
	for (const b of content) {
		if (!b || typeof b !== "object") continue;
		const blk = b as Record<string, unknown>;
		if (blk.type === "text" && typeof blk.text === "string") {
			parts.push(blk.text);
		} else if (blk.type === "toolCall") {
			const name = typeof blk.name === "string" ? blk.name : "?";
			let args = "";
			try {
				args = JSON.stringify(blk.arguments ?? {});
			} catch {
				args = "";
			}
			if (args.length > MAX_TOOL_ARGS) args = args.slice(0, MAX_TOOL_ARGS);
			parts.push(`[tool:${name}] ${args}`);
		}
		// thinking / image / autres blocks : ignorés
	}
	return parts.join("\n");
}

export function parseSessionFile(filePath: string, sessionFile: string): RawMessage[] {
	const out: RawMessage[] = [];
	let text: string;
	try {
		text = readFileSync(filePath, "utf8");
	} catch {
		return out;
	}
	for (const line of text.split("\n")) {
		const trimmed = line.trim();
		if (!trimmed) continue;
		let entry: any;
		try {
			entry = JSON.parse(trimmed);
		} catch {
			continue; // ligne corrompue : ignorée
		}
		if (!entry || entry.type !== "message" || !entry.message) continue;
		const msg = entry.message;
		const role = typeof msg.role === "string" ? msg.role : "";
		if (!role || role === "system") continue;
		let content = blocksToText(msg.content);
		if (INJECTED.test(content)) continue;
		content = content.trim();
		if (!content) continue;
		if (content.length > MAX_CONTENT) content = content.slice(0, MAX_CONTENT);
		out.push({
			session_file: sessionFile,
			ts: typeof entry.timestamp === "string" ? entry.timestamp : "",
			role,
			tool_name:
				role === "toolResult" && typeof msg.toolName === "string" ? msg.toolName : null,
			model: typeof msg.model === "string" ? msg.model : null,
			is_error: role === "toolResult" && msg.isError === true,
			content,
		});
	}
	return out;
}
