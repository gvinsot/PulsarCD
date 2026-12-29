# Backend

- `api.py` assemble l'application (middlewares, routeurs, montages) ; seul
  `main.py` le charge, aucun autre module de `backend/` ne doit l'importer.
  `app_state.py` porte les services, registres et caches partagés, que
  `lifespan.py` initialise et ferme. Lire l'état par `app_state.<nom>` au moment
  de l'appel, et le remplacer dans les tests sur `backend.app_state`. Une
  fonction se patche dans le module où l'appelant la lit, pas sur `backend.api`.
  Ajouter les endpoints dans le module de domaine de `routes/`. Les routes preview, notifications et historique ont aussi leurs
  modules dédiés à la racine de `backend/`.
- Pour une route nouvelle ou modifiée, vérifier la politique centrale dans
  `auth_middleware.py` et tester les rôles non authentifié, viewer et admin
  selon les droits attendus. Examiner aussi les appelants MCP concernés.
- Garder les opérations réseau asynchrones dans les chemins async ; respecter
  les délais, annulations et fermetures des clients existants.
- Tâches de fond : `background_tasks.TaskSet` (référence conservée, annulation à
  l'arrêt). Commandes locales : `local_shell.py`, jamais `subprocess.run` dans
  une coroutine. Heure UTC naïve : `shared/clock.utcnow()`. Ruff le vérifie.
- Les builds, tests et déploiements manuels passent par `stack_actions.py`,
  commun aux routes REST et aux outils MCP.
- Réutiliser `durable_json.py` pour la persistance JSON durable. Vérifier la
  compatibilité des données existantes lors d'un changement de schéma.
- Une modification de configuration peut toucher `config.py`, `config_file.py`,
  les routes de configuration, l'interface Settings et le compose Swarm.
- Pour les tests HTTP, partir des fixtures `client` et `auth_headers` de
  `tests/conftest.py` : leur lifespan remplace l'infrastructure par des doubles.
  Les tests de stockage utilisent VictoriaLogs via la fixture `vlogs`.
- Validation ciblée : `bash scripts/dev.sh python tests/test_api.py -q`
  et les fichiers `tests/test_<domaine>.py` concernés, puis le contrôle complet.
