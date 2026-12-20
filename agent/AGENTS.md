# Agent de collecte (Go)

- Module Go autonome (`go.mod`), bibliothèque standard uniquement. Point
  d'entrée `cmd/pulsarcd-agent`, assemblage dans `internal/agent` : collecteur
  Docker (`internal/docker`), writer VictoriaLogs (`internal/victorialogs`) et
  poller d'actions (`internal/actions`). `internal/config` charge les
  paramètres `AGENT_*` et les secrets Docker.
- Les journaux et métriques vont directement à VictoriaLogs ; le backend reçoit
  les demandes/réponses d'actions (`/api/agent/actions`, `/api/agent/result`,
  `/api/agent/system-error`). Préserver cette séparation, l'identité de l'hôte
  dans les écritures et le format des enregistrements lu par le backend
  (`shared/victorialogs.py` : kinds, champs de flux, noms de champs).
- `internal/logparse` et `internal/accesslog` reproduisent
  `shared/log_utils.py` et `shared/access_log.py`, encore utilisés par le
  backend. Une règle modifiée d'un côté doit l'être de l'autre.
- Aucune ligne de journal ne doit être perdue ni envoyée deux fois : la
  position d'un conteneur (horodatage + lignes déjà envoyées à cet horodatage)
  n'avance que par `Collector.Commit`, après une écriture VictoriaLogs réussie.
  Une lecture Docker coupée à `Client.LogLimit` est détectée ; la ligne
  incomplète est écartée et relue au cycle suivant.
- Garder des délais sur chaque appel réseau, l'arrêt propre sur SIGTERM
  (contexte annulé) et la concurrence bornée des requêtes Docker. Un identifiant
  de conteneur reçu du backend est toujours échappé dans le chemin de l'API.
- Les tests sont à côté du code (`*_test.go`) : Docker et le backend sont
  simulés par `httptest`, VictoriaLogs est un binaire jetable
  (`victoria-logs` sur PATH ou `VL_TEST_URL`, sinon ces tests sont ignorés).
  Lancer `bash scripts/dev.sh agent` (gofmt, go vet, go test). Ne pas tester
  d'action contre le socket Docker de production.
- `Dockerfile.agent` exécute go vet et go test puis compile un binaire statique
  pour chaque plateforme cible ; mettre à jour la version de Go à la fois dans
  `go.mod` et dans l'image de build.
