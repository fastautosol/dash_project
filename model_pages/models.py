# 2026.11.29  17.00
from pathlib import Path
import re

PHOTO_EXT = "jpg"
BASE_DIR = Path(__file__).resolve().parent.parent
ASSETS_DIR = BASE_DIR / "model_assets"

MODELS = [
    {
        "id": "model1",
        "name": "Amara Vance",
        "niche": "Luxury Travel & Private Diaries",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-1",
        "caption": "My favorite moments never make it to Instagram... saved the full uncensored set for my VIPs below ✨",
    },
    {
        "id": "model2",
        "name": "Sofia Vega",
        "niche": "Mediterranean Sun & Late Nights",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-3",
        "caption": "Always chasing warm weather and golden hours. Come see what happened after the camera turned off 🤍",
    },
    {
        "id": "model3",
        "name": "Sienna Brooks",
        "niche": "City Escapes & Afterhours",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-5",
        "caption": "Just a little sneak peek from my camera roll—the rest of this shoot is waiting in my private gallery 👀",
    },
    {
        "id": "model4",
        "name": "Zoe Wilder",
        "niche": "Beach Days & Island Life",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-4",
        "caption": "Salt air, sun-kissed skin, and a private folder full of photos too bold for public feeds 🌴",
    },
    {
        "id": "model5",
        "name": "Maya Lin",
        "niche": "Pilates, Coffee & City Nights",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-2",
        "caption": "Soft mornings and wild nights. Unlock my private feed to see the uncut version of this set 🖤",
    },
    {
        "id": "model6",
        "name": "Chloe Throne",
        "niche": "Resort Life & VIP Access",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-6",
        "caption": "Caught in the moment. If you like this preview, you’re going to love the full collection on my VIP page ✨",
    },
    {
        "id": "model7",
        "name": "Aria Luna",
        "niche": "Aesthetic Living & Secret Sets",
        "fanvue": "https://www.fanvue.com/fastmedia.aimodels/fv-7",
        "caption": "Keeping things a little mysterious here—tap below if you want full access to my private world 💫",
    },
]


def slugify(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def _discover_photos(model_id):
    model_dir = ASSETS_DIR / model_id
    if not model_dir.is_dir():
        return []
    files = sorted(model_dir.glob(f"img_*.{PHOTO_EXT}"))
    return [f"/model_assets/{model_id}/{f.name}" for f in files]


def _discover_videos(model_id, limit=5):
    """Video PREVIEW THUMBNAILS, named vid_*.jpg — the row links to Fanvue"""
    model_dir = ASSETS_DIR / model_id
    if not model_dir.is_dir():
        return []
    files = sorted(model_dir.glob(f"vid_*.{PHOTO_EXT}"))
    return [f"/model_assets/{model_id}/{f.name}" for f in files[:limit]]


for model in MODELS:
    model["model_slug"] = slugify(model["name"])
    model["photos"] = _discover_photos(model["id"])
    model["cover"] = model["photos"][0] if model["photos"] else None
    model["video_thumbs"] = _discover_videos(model["id"])

MODELS_BY_ID = {
    model["id"]: model
    for model in MODELS
}

MODELS_BY_SLUG = {
    model["model_slug"]: model
    for model in MODELS
}
