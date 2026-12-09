# pi-mem

Extensions et outils de mémoire pour [pi](https://github.com/earendil-works/pi) (coding agent harness).

## Extensions

### [session-memory](./session-memory)

Accès en SQL lecture seule à l'historique des sessions du projet courant (DuckDB embarqué + extension `fts`, recherche full-text BM25). Exposés via `memory_sql` et `memory_schema`.

Voir [session-memory/README.md](./session-memory/README.md) pour l'installation.

## Utilisation sur un autre déploiement de pi

```bash
git clone https://github.com/felkhayer/pi-mem.git
cp -r pi-mem/session-memory ~/.pi/agent/extensions/session-memory
cd ~/.pi/agent/extensions/session-memory && npm install
# puis /reload dans pi (ou nouvelle session)
```
