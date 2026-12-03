# STF Minute API

API du projet **La Minute Utile du Musicien (MUdM)**. Elle fournit les calculs musicaux nécessaires au visualiseur de manche : notes, gammes, accords et intervalles selon l'instrument, l'accordage et le nombre de frettes.

## Architecture actuelle

Le visualiseur utilise un **Cloudflare Worker Python autonome, sans PostgreSQL**. Les vidéos et PDF sont consultés via les catalogues JSON statiques de GitHub Pages ; ils ne nécessitent plus l'ancienne API Render.

- [Catalogue MUdM](https://stfagy.github.io/mudm/)
- [Worker : contrôle de disponibilité](https://stf-minute-api.stfaugy.workers.dev/health)
- [Collecteur MUdM](https://github.com/stfagy/minute_utile_du_musicien)
- [Visualiseur intervalle](https://github.com/stfagy/intervalle)

### Branches et fichiers

| Branche | Contenu |
| --- | --- |
| `master` | API historique FastAPI, avec PostgreSQL et configuration Render |
| [`migration/cloudflare-fretboard`](https://github.com/stfagy/stf_minute_api/tree/migration/cloudflare-fretboard) | Worker autonome, configuration et tests |

La [PR #1](https://github.com/stfagy/stf_minute_api/pull/1) est encore en brouillon au 3 décembre 2026, malgré la disponibilité constatée du Worker. Son ancien descriptif de migration n'est plus à jour. Réconcilier la branche et le déploiement réel avant fusion ; ne pas relancer Render par défaut.

| Fichier | Rôle |
| --- | --- |
| `main.py` | API historique : vidéos, difficultés, santé SQL, fretboard |
| `music_utils.py` | Moteur musical historique |
| `render.yaml` | Configuration historique Render |
| `requirements.txt` | Dépendances historiques |
| `cloudflare/src/main.py` | API Worker et validation des paramètres |
| `cloudflare/src/music_utils.py` | Copie du moteur musical |
| `cloudflare/pyproject.toml` | Dépendances du Worker |
| `cloudflare/wrangler.jsonc` | Configuration du déploiement |
| `cloudflare/tests/test_music_utils.py` | Tests unitaires du moteur |

## API Cloudflare

URL de base : `https://stf-minute-api.stfaugy.workers.dev`

| Méthode | Route | Description |
| --- | --- | --- |
| GET | `/health` | Retourne `{"ok":true}` ; ne contrôle pas PostgreSQL |
| GET | `/fretboard` | Calcule les positions des notes sur le manche |

### Paramètres de /fretboard

| Paramètre | Type | Défaut / contraintes |
| --- | --- | --- |
| `root` | chaîne | C ; notes chromatiques en notation avec dièses |
| `pattern` | liste d'entiers | obligatoire, 1 à 12 valeurs de 0 à 11 (demi-tons) |
| `tuning` | liste de chaînes | G, C, E, A ; 1 à 12 cordes |
| `frets` | entier | 12 ; de 0 à 36 |

Les listes sont transmises sous forme de paramètres répétés. Encoder les dièses sous la forme `%23`.

Exemple : gamme majeure de Do à l'ukulélé.

```bash
curl 'https://stf-minute-api.stfaugy.workers.dev/fretboard?root=C&pattern=0&pattern=2&pattern=4&pattern=5&pattern=7&pattern=9&pattern=11&tuning=G&tuning=C&tuning=E&tuning=A&frets=12'
```

La réponse JSON contient :
- `board` : une liste par corde, avec les champs `fret`, `note`, `interval`, `color` et `index` pour chaque position retenue ; les cordes sont renvoyées dans l'ordre inverse de `tuning`.
- `scale_notes` : noms des notes du motif demandé, dans l'ordre de `pattern`.

Les paramètres invalides sont rejetés (HTTP 400 ou 422 selon la validation). Le Worker autorise l'origine web `https://stfagy.github.io` via CORS. CORS n'est pas une authentification.

## Développement du Worker

Prérequis : Python 3.13 ou supérieur, Node.js, uv et un compte Cloudflare autorisé pour le déploiement.

```bash
git switch migration/cloudflare-fretboard
cd cloudflare
uv run pywrangler dev
```

Tester localement sur `http://127.0.0.1:8787`.

Tests du moteur, sans connexion réseau ni base de données :

```bash
python -m unittest discover -s tests -v
```

Après validation fonctionnelle et contrôle du compte Cloudflare, le déploiement manuel documenté utilise `uv run pywrangler deploy`. Aucun déploiement ne doit être lancé pour une simple modification documentaire.

## Ancienne API FastAPI / Render

L'ancienne version expose `/health`, `/videos`, `/difficulties` et `/fretboard`. Elle exige une variable `DATABASE_URL` et initialise un pool PostgreSQL au démarrage. Les routes de catalogue sont historiques ; elles ne sont pas présentes sur le Worker.

La base Render historique a été supprimée en novembre 2026 selon la documentation MUdM. La configuration `render.yaml` demeure dans Git avec `autoDeploy: true` : vérifier la désactivation ou la suppression effective du service avant de considérer tout risque de redéploiement comme éliminé. Ne pas reconnecter l'ancienne API à la base Aiven sans besoin et validation explicites.

## Audit du 3 décembre 2026

Contrôles depuis STF-DELL :
- Worker `/health` : HTTP 200 avec un User-Agent de navigateur.
- Worker `/fretboard` : HTTP 200, CORS conforme pour GitHub Pages ; 37 frettes rejetées (HTTP 400).
- Trois tests unitaires existants exécutés avec succès sur une copie temporaire des sources de la branche Worker.
- Ancien endpoint Render : délai de lecture dépassé ; état exact du service non confirmé.

### Points à améliorer

1. **Exactitude musicale** : pour le motif de Do majeur `[0,4,7]`, le Worker retourne actuellement `["C","D#","E#"]` au lieu de `["C","E","G"]`. La logique de nommage suppose des degrés diatoniques consécutifs pour les motifs autres que les pentatoniques. Corriger le nommage et ajouter des assertions sur les noms et leur correspondance avec les hauteurs pour accords, gammes et tonalités altérées. Les trois tests actuels ne détectent pas cette erreur.
2. **Branches** : intégrer la branche Worker à la branche de référence après revue, sans déploiement automatique non maîtrisé.
3. **Moteur dupliqué** : les deux fichiers `music_utils.py` du dépôt sont identiques au moment de l'audit. Étudier une source de référence commune avec le visualiseur intervalle.
4. **Validation et tests** : couvrir les notes avec bémols, les doublons de motif, les limites et les réponses HTTP ; ajouter une CI GitHub Actions.
5. **Maintenance** : verrouiller les versions de dépendances, compléter le .gitignore et clarifier le devenir du code Render historique.

## Sécurité

Dépôt public : ne jamais y enregistrer de secrets, de chaînes de connexion, de cookies ni de références privées ou signées de vidéos de formation. Le Worker musical ne requiert aucun accès à la base de données ni aux comptes d'abonnement.

Les futures formations privées du projet MUdM doivent rester séparées de cette API musicale publique.

Documenter les évolutions significatives dans le contexte technique du collecteur MUdM. Les changements de code et de déploiement doivent être testés et traçables.
