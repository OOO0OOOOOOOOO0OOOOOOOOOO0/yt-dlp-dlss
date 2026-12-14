#!/usr/bin/env python3
"""
Backend Flask — Téléchargeur YouTube + Interpolation RIFE
Sert l'interface web et expose une API + un flux d'événements (SSE)
pour suivre la progression en direct.

Lancement :
    pip install flask yt-dlp
    python app.py
    -> ouvre http://127.0.0.1:5000
"""

import os
import re
import json
import math
import queue
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path

from flask import Flask, Response, jsonify, request, send_from_directory

try:
    import yt_dlp
except ImportError:
    raise SystemExit("Installe d'abord: pip install yt-dlp")

import psutil

app = Flask(__name__, static_folder="static", static_url_path="/static")

JOBS = {}  # job_id -> {"queue": Queue, "status": str, "cancel_event": Event, "proc": Popen|None}


class JobCancelled(Exception):
    """Levée quand l'utilisateur annule un job en cours."""
    pass


# Modèles intégrés (compilés dans l'exe, pas de fichiers à scanner) pour le moteur Anime4K
# (Anime4KCPP v3.2 — cf. https://github.com/TianZerL/Anime4KCPP/wiki/Model)
ANIME4K_MODELS = [
    {"group": "ACNet (léger, rapide)", "name": "acnet-legacy-gan", "desc": "Amélioration des détails, neutre."},
    {"group": "ACNet (léger, rapide)", "name": "acnet-legacy-hdn0", "desc": "Débruitage modéré."},
    {"group": "ACNet (léger, rapide)", "name": "acnet-legacy-hdn1", "desc": "Débruitage fort."},
    {"group": "ACNet (léger, rapide)", "name": "acnet-legacy-hdn2", "desc": "Débruitage agressif."},
    {"group": "ACNet (léger, rapide)", "name": "acnet-legacy-hdn3", "desc": "Débruitage extrême."},
    {"group": "ACNet f8b4", "name": "acnet-f8b4", "desc": "VGG léger, neutre."},
    {"group": "ACNet f8b4", "name": "acnet-f8b4-hdn", "desc": "VGG léger, débruitage doux."},
    {"group": "ACNet f8b4", "name": "acnet-f8b4-box", "desc": "VGG léger, neutre (variante box, meilleure restauration des traits, légèrement flou)."},
    {"group": "ACNet f8b4", "name": "acnet-f8b4-box-hdn", "desc": "VGG léger, débruitage doux (variante box)."},
    {"group": "ACNet f8b8", "name": "acnet-f8b8", "desc": "VGG léger, neutre."},
    {"group": "ACNet f8b8", "name": "acnet-f8b8-hdn", "desc": "VGG léger, débruitage doux."},
    {"group": "ACNet f8b8", "name": "acnet-f8b8-box", "desc": "VGG léger, neutre (variante box)."},
    {"group": "ACNet f8b8", "name": "acnet-f8b8-box-hdn", "desc": "VGG léger, débruitage doux (variante box)."},
    {"group": "ACNet f8b18", "name": "acnet-f8b18", "desc": "VGG léger, neutre."},
    {"group": "ACNet f8b18", "name": "acnet-f8b18-hdn", "desc": "VGG léger, débruitage doux."},
    {"group": "ACNet f8b18", "name": "acnet-f8b18-box", "desc": "VGG léger, neutre (variante box)."},
    {"group": "ACNet f8b18", "name": "acnet-f8b18-box-hdn", "desc": "VGG léger, débruitage doux (variante box)."},
    {"group": "ARNet f8b8", "name": "arnet-f8b8", "desc": "ResNet léger, neutre."},
    {"group": "ARNet f8b8", "name": "arnet-f8b8-hdn", "desc": "ResNet léger, débruitage doux."},
    {"group": "ARNet f8b8", "name": "arnet-f8b8-box", "desc": "ResNet léger, neutre (variante box)."},
    {"group": "ARNet f8b8", "name": "arnet-f8b8-box-hdn", "desc": "ResNet léger, débruitage doux (variante box)."},
    {"group": "ARNet f8b16", "name": "arnet-f8b16", "desc": "ResNet léger, neutre."},
    {"group": "ARNet f8b16", "name": "arnet-f8b16-hdn", "desc": "ResNet léger, débruitage doux."},
    {"group": "ARNet f8b16", "name": "arnet-f8b16-box", "desc": "ResNet léger, neutre (variante box)."},
    {"group": "ARNet f8b16", "name": "arnet-f8b16-box-hdn", "desc": "ResNet léger, débruitage doux (variante box)."},
    {"group": "ARNet f8b32", "name": "arnet-f8b32", "desc": "ResNet, neutre."},
    {"group": "ARNet f8b32", "name": "arnet-f8b32-hdn", "desc": "ResNet, débruitage doux."},
    {"group": "ARNet f8b32", "name": "arnet-f8b32-box", "desc": "ResNet, neutre (variante box)."},
    {"group": "ARNet f8b32", "name": "arnet-f8b32-box-hdn", "desc": "ResNet, débruitage doux (variante box)."},
    {"group": "ARNet f8b64 (qualité max)", "name": "arnet-f8b64", "desc": "ResNet, neutre, le plus lourd."},
    {"group": "ARNet f8b64 (qualité max)", "name": "arnet-f8b64-hdn", "desc": "ResNet, débruitage doux, le plus lourd."},
    {"group": "ARNet f8b64 (qualité max)", "name": "arnet-f8b64-box", "desc": "ResNet, neutre (variante box), le plus lourd."},
    {"group": "ARNet f8b64 (qualité max)", "name": "arnet-f8b64-box-hdn", "desc": "ResNet, débruitage doux (variante box), le plus lourd."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f16", "desc": "Léger, neutre."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f16-dn", "desc": "Léger, débruite et adoucit."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f16-ds", "desc": "Léger, débruite et accentue."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f32", "desc": "Neutre."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f32-dn", "desc": "Débruite et adoucit."},
    {"group": "ArtCNN (Artoriuz)", "name": "artcnn-c4f32-ds", "desc": "Débruite et accentue."},
    {"group": "FSRCNNX", "name": "fsrcnnx-f8b4", "desc": "Léger débruitage."},
    {"group": "FSRCNNX", "name": "fsrcnnx-f8b4-distort-plus", "desc": "Débruitage fort."},
    {"group": "FSRCNNX", "name": "fsrcnnx-f16b4", "desc": "Léger débruitage."},
    {"group": "FSRCNNX", "name": "fsrcnnx-f16b4-distort-plus", "desc": "Débruitage fort."},
]

QUALITES = {
    "144p":  "bestvideo[height<=144]+bestaudio/best[height<=144]",
    "240p":  "bestvideo[height<=240]+bestaudio/best[height<=240]",
    "360p":  "bestvideo[height<=360]+bestaudio/best[height<=360]",
    "480p":  "bestvideo[height<=480]+bestaudio/best[height<=480]",
    "720p":  "bestvideo[height<=720]+bestaudio/best[height<=720]",
    "1080p": "bestvideo[height<=1080]+bestaudio/best[height<=1080]",
    "1440p": "bestvideo[height<=1440]+bestaudio/best[height<=1440]",
    "2160p": "bestvideo[height<=2160]+bestaudio/best[height<=2160]",
    "best":  "bestvideo+bestaudio/best",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def emit(job_id, event, data):
    JOBS[job_id]["queue"].put({"event": event, "data": data})


def check_exe(name: str) -> bool:
    return shutil.which(name) is not None


def get_fps(video_path: Path) -> float:
    out = subprocess.check_output([
        "ffprobe", "-v", "0", "-select_streams", "v:0",
        "-show_entries", "stream=r_frame_rate", "-of", "csv=p=0", str(video_path)
    ], text=True).strip()
    num, den = out.split("/")
    return float(num) / float(den)


def run_pipeline(job_id, source_mode, url, quality, out_dir, do_upscale, upscale_engine, upscale_exe, upscale_model,
                  do_interp, fps_target, rife_exe, tile=0, threads="", local_file="",
                  anime4k_exe="", anime4k_model="acnet-legacy-gan", anime4k_factor=2,
                  anime4k_processor="auto", anime4k_threads=""):
    cancel_event = JOBS[job_id]["cancel_event"]

    def check_cancel():
        if cancel_event.is_set():
            raise JobCancelled()

    try:
        out_dir = Path(out_dir).expanduser()
        out_dir.mkdir(parents=True, exist_ok=True)

        if source_mode == "local":
            video_path = Path(local_file)
            if not video_path.is_file():
                raise RuntimeError(f"Fichier introuvable : {video_path}")
            emit(job_id, "status", f"Fichier importé : {video_path.name}")
            emit(job_id, "progress", {"stage": "download", "percent": 100})

        else:
            check_cancel()
            emit(job_id, "status", "Analyse de l'URL...")
            fusion_annoncee = {"done": False}

            def hook(d):
                if cancel_event.is_set():
                    raise JobCancelled()
                if d["status"] == "downloading":
                    pct = 0.0
                    if d.get("total_bytes"):
                        pct = (d.get("downloaded_bytes", 0) / d["total_bytes"]) * 100
                    elif d.get("total_bytes_estimate"):
                        pct = (d.get("downloaded_bytes", 0) / d["total_bytes_estimate"]) * 100
                    pct = max(0.0, min(100.0, pct))

                    speed = d.get("speed")
                    speed_str = f"{speed / 1024:.0f} KB/s" if speed else "—"
                    eta = d.get("eta")
                    eta_str = f"{eta}s" if eta is not None else "—"

                    emit(job_id, "progress", {
                        "stage": "download",
                        "percent": round(pct, 1),
                        "speed": speed_str,
                        "eta": eta_str,
                    })
                elif d["status"] == "finished":
                    emit(job_id, "progress", {"stage": "download", "percent": 100})
                    if not fusion_annoncee["done"]:
                        fusion_annoncee["done"] = True
                        emit(job_id, "status", "Fusion audio/vidéo...")

            options = {
                "format": QUALITES.get(quality, QUALITES["best"]),
                "outtmpl": str(out_dir / "%(title)s.%(ext)s"),
                "merge_output_format": "mp4",
                "progress_hooks": [hook],
                "noplaylist": True,
                "quiet": True,
                "no_warnings": True,
            }

            try:
                with yt_dlp.YoutubeDL(options) as ydl:
                    info = ydl.extract_info(url, download=True)
                    video_path = Path(ydl.prepare_filename(info)).with_suffix(".mp4")
            except JobCancelled:
                raise
            except Exception:
                if cancel_event.is_set():
                    raise JobCancelled()
                raise

            if not video_path.exists():
                # Fallback : yt-dlp a pu produire un nom légèrement différent
                # (caractères spéciaux du titre, extension finale, etc.)
                candidats = sorted(out_dir.glob("*.mp4"), key=lambda p: p.stat().st_mtime, reverse=True)
                if candidats:
                    video_path = candidats[0]
                else:
                    raise RuntimeError(
                        f"Le fichier téléchargé est introuvable dans {out_dir}. "
                        "Le téléchargement a probablement échoué avant la fin."
                    )

            emit(job_id, "status", f"Téléchargé : {video_path.name}")

        result_path = video_path

        # Ordre correct : upscale d'abord (RIFE travaille mieux sur des détails nets
        # et sur un nombre de frames non multiplié), interpolation ensuite.
        if do_upscale:
            check_cancel()
            if upscale_engine == "anime4k":
                result_path = upscale_anime4k(job_id, result_path, anime4k_exe, anime4k_model,
                                               anime4k_factor, anime4k_processor, anime4k_threads, out_dir)
            else:
                result_path = upscale(job_id, result_path, upscale_exe, upscale_model, out_dir,
                                       tile=tile, threads=threads)

        if do_interp:
            check_cancel()
            result_path = interpolate(job_id, result_path, int(fps_target), rife_exe, out_dir)

        JOBS[job_id]["status"] = "done"
        emit(job_id, "done", {"file": str(result_path.name), "path": str(result_path)})

    except JobCancelled:
        JOBS[job_id]["status"] = "cancelled"
        emit(job_id, "cancelled", "Annulé par l'utilisateur")
    except Exception as e:
        JOBS[job_id]["status"] = "error"
        emit(job_id, "error", str(e))


def _terminate(proc):
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def run_cmd(job_id, cmd, error_prefix="Commande échouée", cwd=None):
    """Lance une commande, annulable, et remonte stderr en cas d'échec (au lieu de l'avaler).
    stderr est redirigé vers un fichier temporaire (pas un pipe) pour éviter tout blocage
    si la commande écrit beaucoup de sortie (ex: ffmpeg) pendant qu'on ne la lit pas encore."""
    cancel_event = JOBS[job_id]["cancel_event"]
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as errf:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf, cwd=cwd)
        JOBS[job_id]["proc"] = proc
        try:
            while proc.poll() is None:
                if cancel_event.is_set():
                    _terminate(proc)
                    raise JobCancelled()
                time.sleep(0.3)
        finally:
            JOBS[job_id]["proc"] = None
        if proc.returncode != 0:
            errf.seek(0)
            stderr = errf.read()
            stderr_tail = "\n".join(stderr.strip().splitlines()[-8:]) if stderr else "(pas de sortie d'erreur)"
            raise RuntimeError(f"{error_prefix}\nCommande: {' '.join(str(c) for c in cmd)}\n{stderr_tail}")
    return proc


def count_files(folder: Path, pattern: str = "*.png") -> int:
    try:
        return sum(1 for _ in folder.glob(pattern))
    except FileNotFoundError:
        return 0


def run_with_progress(job_id, cmd, watch_folder: Path, total: int, stage: str, base_pct=0, span=100,
                       cwd=None, pattern: str = "*.png"):
    """Lance une commande et émet la progression en comptant les fichiers produits. Annulable."""
    cancel_event = JOBS[job_id]["cancel_event"]
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as errf:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf, cwd=cwd)
        JOBS[job_id]["proc"] = proc
        try:
            while proc.poll() is None:
                if cancel_event.is_set():
                    _terminate(proc)
                    raise JobCancelled()
                done = count_files(watch_folder, pattern)
                pct = base_pct + (min(done / max(total, 1), 1.0) * span)
                emit(job_id, "progress", {"stage": stage, "percent": round(pct, 1)})
                time.sleep(1)
        finally:
            JOBS[job_id]["proc"] = None
        if proc.returncode != 0:
            errf.seek(0)
            stderr = errf.read()
            stderr_tail = "\n".join(stderr.strip().splitlines()[-8:]) if stderr else "(pas de sortie d'erreur)"
            raise RuntimeError(f"Échec de la commande : {' '.join(str(c) for c in cmd)}\n{stderr_tail}")


def run_indeterminate(job_id, cmd, stage, cwd=None):
    """Lance une commande longue sans marqueur de progression fiable (ex: Anime4K, qui
    traite la vidéo en un seul passage) et émet une progression approximative qui monte
    doucement jusqu'à 90% tant que le process tourne, annulable."""
    cancel_event = JOBS[job_id]["cancel_event"]
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as errf:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=errf, cwd=cwd)
        JOBS[job_id]["proc"] = proc
        pct = 0
        try:
            while proc.poll() is None:
                if cancel_event.is_set():
                    _terminate(proc)
                    raise JobCancelled()
                pct = min(pct + 2, 90)
                emit(job_id, "progress", {"stage": stage, "percent": pct})
                time.sleep(1.5)
        finally:
            JOBS[job_id]["proc"] = None
        if proc.returncode != 0:
            errf.seek(0)
            stderr = errf.read()
            stderr_tail = "\n".join(stderr.strip().splitlines()[-8:]) if stderr else "(pas de sortie d'erreur)"
            raise RuntimeError(f"Échec Anime4K\nCommande: {' '.join(str(c) for c in cmd)}\n{stderr_tail}")


def upscale(job_id, video_path, upscale_exe, upscale_model, out_dir, tile=0, threads=""):
    """Upscale via realesrgan-ncnn-vulkan, frame par frame. Fait AVANT l'interpolation.
    Utilise le JPG pour les frames extraites : bien plus rapide à écrire/lire que le PNG
    sur un gros volume de frames, pour une perte de qualité imperceptible avant upscale."""
    emit(job_id, "status", "Upscale — extraction des frames...")
    emit(job_id, "progress", {"stage": "upscale", "percent": 0})

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        frames_in = tmp / "in"
        frames_out = tmp / "out"
        frames_in.mkdir()
        frames_out.mkdir()

        # qscale:v 2 = qualité JPG quasi-transparente, extraction nettement plus rapide que PNG
        run_cmd(job_id, ["ffmpeg", "-y", "-i", str(video_path), "-qscale:v", "2", str(frames_in / "%08d.jpg")],
                "Échec de l'extraction des frames (ffmpeg)")

        total_frames = count_files(frames_in, "*.jpg")
        if total_frames == 0:
            raise RuntimeError("Aucune frame extraite — vérifie que le fichier vidéo téléchargé est valide.")
        emit(job_id, "progress", {"stage": "upscale", "percent": 15})

        emit(job_id, "status", f"Upscale — traitement Real-ESRGAN ({total_frames} frames)...")
        cmd = [upscale_exe, "-i", str(frames_in), "-o", str(frames_out)]
        if upscale_model:
            cmd += ["-n", upscale_model]
        if tile:
            cmd += ["-t", str(tile)]
        if threads:
            cmd += ["-j", threads]
        # Note : cet exe n'a pas d'option -f pour forcer le format de sortie,
        # il écrit toujours en PNG. On surveille donc *.png, pas *.jpg.
        run_with_progress(job_id, cmd, frames_out, total_frames, "upscale", base_pct=15, span=75,
                           cwd=str(Path(upscale_exe).parent), pattern="*.png")

        fps_source = get_fps(video_path)
        emit(job_id, "status", "Upscale — réassemblage...")
        emit(job_id, "progress", {"stage": "upscale", "percent": 92})

        video_noaudio = tmp / "noaudio.mp4"
        run_cmd(job_id, [
            "ffmpeg", "-y", "-framerate", str(fps_source), "-i", str(frames_out / "%08d.png"),
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "16", str(video_noaudio)
        ], "Échec du réassemblage vidéo (ffmpeg)")

        sortie = out_dir / f"{video_path.stem}_upscaled.mp4"
        run_cmd(job_id, [
            "ffmpeg", "-y", "-i", str(video_noaudio), "-i", str(video_path),
            "-map", "0:v:0", "-map", "1:a:0?", "-c:v", "copy", "-c:a", "aac", str(sortie)
        ], "Échec du remux audio (ffmpeg)")

    emit(job_id, "progress", {"stage": "upscale", "percent": 100})
    return sortie


def upscale_anime4k(job_id, video_path, exe_path, model, factor, processor, threads, out_dir):
    """Upscale via ac_cli (Anime4KCPP), en un seul passage vidéo->vidéo (pas d'extraction
    de frames, donc pas de progression exacte — voir run_indeterminate)."""
    emit(job_id, "status", f"Upscale (Anime4K) — modèle {model}, facteur x{factor}...")
    emit(job_id, "progress", {"stage": "upscale", "percent": 0})

    sortie = out_dir / f"{video_path.stem}_anime4k.mp4"
    cmd = [exe_path, "video", "-i", str(video_path), "-o", str(sortie),
           "-m", model, "-f", str(factor), "-p", processor or "auto"]
    if threads:
        cmd += ["-t", str(threads)]

    run_indeterminate(job_id, cmd, "upscale", cwd=str(Path(exe_path).parent))

    if not sortie.exists():
        raise RuntimeError("Anime4K n'a produit aucun fichier de sortie — vérifie le modèle et le processeur choisis.")

    emit(job_id, "progress", {"stage": "upscale", "percent": 100})
    return sortie


def interpolate(job_id, video_path, fps_target, rife_exe, out_dir):
    fps_source = get_fps(video_path)
    ratio = fps_target / fps_source
    passes = max(1, math.ceil(math.log2(max(ratio, 1.0000001))))
    emit(job_id, "status", f"FPS source {fps_source:.2f} -> {passes} passe(s) RIFE")

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        frames_in = tmp / "in"
        frames_in.mkdir()

        emit(job_id, "status", "Extraction des frames...")
        run_cmd(job_id, ["ffmpeg", "-y", "-i", str(video_path), str(frames_in / "%08d.png")],
                "Échec de l'extraction des frames (ffmpeg)")

        current = frames_in
        for p in range(passes):
            out_p = tmp / f"pass_{p}"
            out_p.mkdir()
            emit(job_id, "status", f"Interpolation RIFE — passe {p + 1}/{passes}")
            emit(job_id, "progress", {"stage": "interpolate", "percent": (p / passes) * 100})
            run_cmd(job_id, [rife_exe, "-i", str(current), "-o", str(out_p)], "Échec de RIFE",
                    cwd=str(Path(rife_exe).parent))
            current = out_p

        emit(job_id, "progress", {"stage": "interpolate", "percent": 100})
        fps_final = fps_source * (2 ** passes)
        emit(job_id, "status", f"Réassemblage à {fps_final:.2f} fps...")

        video_noaudio = tmp / "noaudio.mp4"
        run_cmd(job_id, [
            "ffmpeg", "-y", "-framerate", str(fps_final), "-i", str(current / "%08d.png"),
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "16", str(video_noaudio)
        ], "Échec du réassemblage vidéo (ffmpeg)")

        emit(job_id, "status", "Ajout de l'audio d'origine...")
        sortie = out_dir / f"{video_path.stem}_interp_{fps_target}fps.mp4"
        run_cmd(job_id, [
            "ffmpeg", "-y", "-i", str(video_noaudio), "-i", str(video_path),
            "-map", "0:v:0", "-map", "1:a:0?", "-c:v", "copy", "-c:a", "aac",
            "-r", str(fps_target), str(sortie)
        ], "Échec du remux audio (ffmpeg)")

    return sortie


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return send_from_directory("static", "index.html")


def get_gpu_stats():
    """Lit les stats GPU via nvidia-smi. Retourne None si indisponible (pas de GPU Nvidia / pas dans PATH)."""
    if not check_exe("nvidia-smi"):
        return None
    try:
        out = subprocess.check_output([
            "nvidia-smi",
            "--query-gpu=name,utilization.gpu,memory.used,memory.total,temperature.gpu",
            "--format=csv,noheader,nounits"
        ], text=True, timeout=2).strip()
        line = out.splitlines()[0]
        name, util, mem_used, mem_total, temp = [x.strip() for x in line.split(",")]
        return {
            "name": name,
            "utilization": float(util),
            "mem_used_mb": float(mem_used),
            "mem_total_mb": float(mem_total),
            "temperature": float(temp),
        }
    except Exception:
        return None


@app.route("/api/system")
def api_system():
    cpu = psutil.cpu_percent(interval=0.15)
    ram = psutil.virtual_memory()
    gpu = get_gpu_stats()
    return jsonify({
        "cpu_percent": cpu,
        "ram_percent": ram.percent,
        "ram_used_gb": round(ram.used / (1024 ** 3), 1),
        "ram_total_gb": round(ram.total / (1024 ** 3), 1),
        "gpu": gpu,
    })


@app.route("/api/check")
def api_check():
    return jsonify({
        "ffmpeg": check_exe("ffmpeg"),
        "ffprobe": check_exe("ffprobe"),
    })


@app.route("/api/list_models", methods=["POST"])
def api_list_models():
    payload = request.get_json(force=True)
    exe_path = clean_path(payload.get("exe_path") or "")
    if not exe_path or not Path(exe_path).is_file():
        return jsonify({"models": [], "error": "Exe introuvable"}), 400

    models_dir = Path(exe_path).parent / "models"
    if not models_dir.is_dir():
        return jsonify({"models": [], "error": f"Dossier 'models' introuvable à côté de l'exe ({models_dir})"}), 400

    noms = sorted({p.stem for p in models_dir.glob("*.param")})
    return jsonify({"models": noms, "models_dir": str(models_dir)})


@app.route("/api/anime4k_models")
def api_anime4k_models():
    return jsonify({"models": ANIME4K_MODELS})


@app.route("/api/validate_path", methods=["POST"])
def api_validate_path():
    payload = request.get_json(force=True)
    raw = (payload.get("path") or "").strip().strip('"').strip("'")
    p = Path(raw)
    return jsonify({
        "input": raw,
        "resolved": str(p.resolve()),
        "exists": p.exists(),
        "is_file": p.is_file() if p.exists() else False,
    })


def clean_path(raw: str) -> str:
    if not raw:
        return ""
    return raw.strip().strip('"').strip("'").strip()


@app.route("/api/start", methods=["POST"])
def api_start():
    payload = request.get_json(force=True)
    source_mode = payload.get("source_mode", "url")  # "url" ou "local"
    url = (payload.get("url") or "").strip()
    local_file = clean_path(payload.get("local_file") or "")
    quality = payload.get("quality", "best")
    out_dir = clean_path(payload.get("out_dir") or "")

    do_upscale = bool(payload.get("upscale"))
    upscale_engine = payload.get("upscale_engine", "realesrgan")  # "realesrgan" ou "anime4k"
    upscale_exe = clean_path(payload.get("upscale_path") or "")
    upscale_model = (payload.get("upscale_model") or "").strip()
    tile = int(payload.get("tile") or 0)
    threads = (payload.get("threads") or "").strip()

    anime4k_exe = clean_path(payload.get("anime4k_path") or "")
    anime4k_model = (payload.get("anime4k_model") or "acnet-legacy-gan").strip()
    anime4k_factor = payload.get("anime4k_factor", 2)
    anime4k_processor = (payload.get("anime4k_processor") or "auto").strip()
    anime4k_threads = (payload.get("anime4k_threads") or "").strip()

    do_interp = bool(payload.get("interpolate"))
    fps_target = payload.get("fps_target", 60)
    rife_exe = clean_path(payload.get("rife_path") or "")

    if source_mode == "local":
        if not local_file or not Path(local_file).is_file():
            return jsonify({"error": f"Fichier vidéo introuvable : {local_file}"}), 400
    else:
        if not url:
            return jsonify({"error": "URL manquante"}), 400

    if not out_dir:
        return jsonify({"error": "Dossier de sortie manquant"}), 400

    if do_upscale and upscale_engine == "anime4k":
        if not (anime4k_exe and Path(anime4k_exe).is_file()):
            return jsonify({"error": f"ac_cli (Anime4K) introuvable : {anime4k_exe}"}), 400
        if not anime4k_model:
            return jsonify({"error": "Choisis un modèle Anime4K"}), 400
    elif do_upscale:
        if not (upscale_exe and Path(upscale_exe).is_file()):
            return jsonify({"error": f"realesrgan introuvable : {upscale_exe}"}), 400
        if not upscale_model:
            return jsonify({"error": "Choisis un modèle Real-ESRGAN"}), 400

    if do_interp and not (rife_exe and Path(rife_exe).is_file()):
        return jsonify({"error": f"rife introuvable : {rife_exe}"}), 400

    job_id = uuid.uuid4().hex
    JOBS[job_id] = {"queue": queue.Queue(), "status": "running", "cancel_event": threading.Event(), "proc": None}

    t = threading.Thread(
        target=run_pipeline,
        args=(job_id, source_mode, url, quality, out_dir, do_upscale, upscale_engine, upscale_exe, upscale_model,
              do_interp, fps_target, rife_exe, tile, threads, local_file,
              anime4k_exe, anime4k_model, anime4k_factor, anime4k_processor, anime4k_threads),
        daemon=True,
    )
    t.start()

    return jsonify({"job_id": job_id})


@app.route("/api/cancel/<job_id>", methods=["POST"])
def api_cancel(job_id):
    job = JOBS.get(job_id)
    if not job:
        return jsonify({"error": "Job inconnu"}), 404
    job["cancel_event"].set()
    proc = job.get("proc")
    if proc is not None and proc.poll() is None:
        try:
            proc.terminate()
        except Exception:
            pass
    return jsonify({"ok": True})


@app.route("/api/stream/<job_id>")
def api_stream(job_id):
    if job_id not in JOBS:
        return "Job inconnu", 404

    def gen():
        q = JOBS[job_id]["queue"]
        while True:
            item = q.get()
            yield f"event: {item['event']}\ndata: {json.dumps(item['data'])}\n\n"
            if item["event"] in ("done", "error", "cancelled"):
                break

    return Response(
        gen(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


if __name__ == "__main__":
    app.run(debug=True, port=5000, threaded=True)
