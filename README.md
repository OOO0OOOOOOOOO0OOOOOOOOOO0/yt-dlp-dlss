# ytpipe : téléchargement, upscale et interpolation vidéo

Interface web locale (Flask) qui enchaîne trois étapes sur une vidéo :

1. **Téléchargement** avec [yt-dlp](https://github.com/yt-dlp/yt-dlp), de 144p à 2160p, ou import d'un fichier déjà sur le disque.
2. **Upscale** (optionnel), image par image :
   - [Real-ESRGAN](https://github.com/xinntao/Real-ESRGAN) (`realesrgan-ncnn-vulkan`) ;
   - ou [Anime4KCPP](https://github.com/TianZerL/Anime4KCPP) (`ac_cli`), avec ses modèles ACNet et ARNet intégrés.
3. **Interpolation** (optionnelle) vers un nombre d'images par seconde cible (60 fps par défaut) avec [RIFE](https://github.com/nihui/rife-ncnn-vulkan) (`rife-ncnn-vulkan`). Le nombre de passes est calculé à partir du fps de la source.

La progression s'affiche en direct dans le navigateur (Server-Sent Events). Un job peut être annulé en cours de route. Si `nvidia-smi` est disponible, l'interface affiche aussi l'utilisation du GPU.

## Prérequis

- Python 3.9+
- [FFmpeg](https://ffmpeg.org) (`ffmpeg` et `ffprobe` dans le `PATH`)
- Selon les étapes voulues : les exécutables Real-ESRGAN, Anime4KCPP ou RIFE (versions ncnn-vulkan). Leur chemin se renseigne dans l'interface. Pour Real-ESRGAN, le dossier `models` doit se trouver à côté de l'exe.

```bash
pip install -r requirements.txt
```

## Lancement

```bash
python app.py
```

Puis ouvre <http://127.0.0.1:5000>.

> Le serveur tourne en mode `debug` de Flask. Garde-le en local et ne l'expose pas sur le réseau.

## API

| Méthode | Route | Rôle |
| --- | --- | --- |
| GET | `/api/check` | Vérifie la présence de `ffmpeg` / `ffprobe` |
| GET | `/api/system` | Stats CPU, RAM et GPU |
| POST | `/api/list_models` | Liste les modèles Real-ESRGAN à côté de l'exe |
| GET | `/api/anime4k_models` | Modèles Anime4K disponibles |
| POST | `/api/validate_path` | Vérifie un chemin saisi |
| POST | `/api/start` | Lance un job, renvoie son identifiant |
| GET | `/api/stream/<job_id>` | Flux de progression (SSE) |
| POST | `/api/cancel/<job_id>` | Annule un job |

## Structure

```
app.py              backend Flask et pipeline de traitement
static/index.html   interface web
```

Les fichiers produits vont dans le dossier de sortie choisi dans l'interface. Le dossier `output/` est ignoré par git.
