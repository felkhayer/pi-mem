# pi-session-memory

Extension pi donnant accès en **SQL lecture seule** à l'historique des sessions du projet courant, via DuckDB embarqué + l'extension officielle `fts` (recherche full-text BM25, stemming français).

## Contenu

```
package.json   manifeste pi + dépendance @duckdb/node-api
index.ts       enregistrement des outils memory_sql / memory_schema + hook session_start
engine.ts      moteur DuckDB : ingest delta (JSONL -> tables), connexion sandboxée, recettes SQL
ingest.ts      parsing des .jsonl de session (filtres system/contenu injecté, toolCalls inclus)
README.md      ce fichier
```

## Installation

1. Copier ce dossier dans `~/.pi/agent/extensions/session-memory/` (global) ou `.pi/extensions/session-memory/` (projet).
2. `cd session-memory && npm install`
3. `/reload` dans pi (ou nouvelle session).

La base DuckDB est créée par projet dans `~/.pi/agent/session-memory/<cwd-encodé>.duckdb`
(même encodage que les dossiers de sessions pi : `--${cwd.replace(/^[/\\]/,"").replace(/[/\\:]/g,"-")}--`).
L'ingest se fait au `session_start` (delta par mtime) et se re-vérifie à chaque appel d'outil.
La session courante est exclue de l'ingest.

## Outils exposés

- **`memory_sql`** — exécute une instruction SQL lecture seule (SELECT/WITH/EXPLAIN/DESCRIBE/SHOW/SUMMARIZE).
  Sandbox : connexion DuckDB `READ_ONLY` + `enable_external_access=false` + allowlist de mots-clés en JS.
- **`memory_schema`** — DDL des tables, statistiques live et recettes SQL prêtes à l'emploi.

Tables : `messages(id, session_file, ts, role, tool_name, model, is_error, content)`,
`sessions(session_file, started_at, ended_at, n_messages, first_prompt, models)`, `ingest_state`.
Recherche full-text : `fts_main_messages.match_bm25(id, 'requête')` (syntaxe FTS : mots, "phrase exacte", OR, NOT, préfixe*).

---

## ⚠️ Guidelines pour le SYSTEM PROMPT

L'extension déclare ses guidelines via `promptGuidelines` dans `index.ts` : pi les injecte
automatiquement dans la section `<rules>` du system prompt quand les outils sont actifs.
**Si vous partagez ou portez cette extension ailleurs** (autre harness, system prompt figé,
ou si les `promptGuidelines` ne sont pas injectées), ajoutez **verbatim** les guidelines
suivantes au system prompt :

### Pour `memory_sql`

```
Use memory_sql when the user refers to past decisions, commands or configuration in this project ('on avait dit…', 'la commande qu'on a utilisée…', 'pourquoi avais-je choisi…'), or asks to aggregate/profile the session history. Read-only DuckDB SQL; tables: messages, sessions; full-text search: fts_main_messages.match_bm25(id, 'query').
```

```
Use memory_schema before writing a non-trivial memory_sql query, to get exact column names and ready-made query recipes (BM25 search, time buckets, per-session profiles).
```

### Pour `memory_schema`

```
Use memory_schema to learn the session-memory table schemas and query recipes before composing memory_sql queries.
```

### Règles de rédaction (pour ne pas casser l'insertion)

- Chaque bullet **nomme explicitement son outil** (`memory_sql`, `memory_schema`) : les
  guidelines sont ajoutées à plat dans `<rules>`, sans préfixe de nom d'outil — une formulation
  « Use this tool when… » serait ambiguë pour le modèle.
- Ne pas les dupliquer si `promptGuidelines` est déjà actif (pi injecte les deux → redondance).
- Version pi : testée avec pi 1.8.0 (`promptGuidelines`, `promptSnippet`, `pi.registerTool`).

### Ajout manuel selon le contexte

- **pi** : déjà automatique via `promptGuidelines` — rien à faire. Pour forcer :
  `pi --append-system-prompt "..."` ou un fichier de contexte projet (AGENTS.md / CLAUDE.md).
- **Autre harness** : coller les trois blocs ci-dessus dans le system prompt, à côté des
  définitions d'outils.

---

## Notes techniques

- Ordre imposé sur la connexion requête : `LOAD fts` **avant** `SET enable_external_access=false`
  (sinon l'autoload de l'extension est coupé et le LOAD échoue).
- `match_bm25` a des effets de bord : l'alias `score` ne peut pas être filtré dans le WHERE du
  même SELECT → **sous-requête obligatoire** (pattern documenté dans les recettes de `memory_schema`).
- Pas de `snippet()`/`highlight()` dans DuckDB 2.0.1 → les excerpts se construisent avec
  `substr(content, greatest(1, strpos(lower(content), terme) - 80), 200)`.
- La table de termes indexés s'appelle `fts_main_messages.dict` (colonnes `termid, term, df`) ;
  `fts_main_messages.terms` ne contient que les postings (`termid, docid, fieldid`).
- Connexions DuckDB ouvertes/fermées par opération (pas de handle persistant) pour limiter les
  conflits de verrou entre deux sessions pi sur le même projet.
- Dépendance épinglée : `@duckdb/node-api@2.0.1-r.1` (embarque DuckDB 2.0.1 stable, qui a son
  binaire `fts` — attention aux builds dev sans binaire d'extension associé).
