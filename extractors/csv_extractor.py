

import io
import logging
import os
from typing import Optional

import pandas as pd
import requests

logger = logging.getLogger(__name__)


GDRIVE_FILE_ID = "1s-x76gQeoM5sqT2Hhcfn087Aw5D__hD"
GDRIVE_DOWNLOAD_URL = f"https://drive.google.com/uc?export=download&id={GDRIVE_FILE_ID}"


def _download_from_gdrive(file_id: str) -> Optional[bytes]:
    """
    Télécharge un fichier public depuis Google Drive.
    Gère la redirection de confirmation (fichiers > 100 MB).
    """
    session = requests.Session()
    url = f"https://drive.google.com/uc?export=download&id={file_id}"

    try:
        response = session.get(url, stream=True, timeout=30)
        response.raise_for_status()

        for key, value in response.cookies.items():
            if key.startswith("download_warning"):
                url = f"{url}&confirm={value}"
                response = session.get(url, stream=True, timeout=30)
                break

        return response.content

    except requests.RequestException as e:
        logger.error(f"Erreur de téléchargement Google Drive (id={file_id}) : {e}")
        return None


def _load_csv_from_bytes(content: bytes) -> Optional[pd.DataFrame]:
    """Parse le contenu CSV depuis des bytes, avec détection d'encodage."""
    for encoding in ["utf-8", "latin-1", "cp1252"]:
        try:
            df = pd.read_csv(io.BytesIO(content), encoding=encoding, sep=None,
                             engine="python", on_bad_lines="warn")
            logger.info(f"CSV chargé avec encoding={encoding}, {len(df)} lignes, colonnes: {list(df.columns)}")
            return df
        except Exception as e:
            logger.debug(f"Échec parsing avec encoding={encoding} : {e}")

    logger.error("Impossible de parser le CSV avec les encodages standards.")
    return None


def _normalize_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    
    df.columns = (
        df.columns
        .str.strip()
        .str.lower()
        .str.replace(r"[\s\-/]+", "_", regex=True)
        .str.replace(r"[^\w]", "", regex=True)
    )

    
    df = df.dropna(how="all")

    initial_len = len(df)
    df = df.drop_duplicates()
    if len(df) < initial_len:
        logger.info(f"  {initial_len - len(df)} doublons supprimés")

    df["source"] = "csv_google_drive"

    return df


def extract_csv(file_id: str = GDRIVE_FILE_ID,
                local_path: Optional[str] = None) -> list[dict]:
    """
    Point d'entrée principal.
    Télécharge et parse le CSV, retourne une liste de dicts pour le pipeline.

    Args:
        file_id:    ID du fichier Google Drive
        local_path: Si fourni, charge ce fichier local plutôt que de télécharger
    """
    if local_path and os.path.exists(local_path):
        logger.info(f"Chargement du fichier local : {local_path}")
        try:
            df = pd.read_csv(local_path, sep=None, engine="python", on_bad_lines="warn")
        except Exception as e:
            logger.error(f"Erreur lecture fichier local : {e}")
            return []
    else:
        logger.info(f"Téléchargement depuis Google Drive (id={file_id})...")
        content = _download_from_gdrive(file_id)
        if content is None:
            return []
        df = _load_csv_from_bytes(content)
        if df is None:
            return []

    df = _normalize_dataframe(df)
    records = df.to_dict(orient="records")
    logger.info(f"CSV extrait : {len(records)} enregistrements")
    return records


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    data = extract_csv()
    print(f"\n {len(data)} enregistrements extraits du CSV")
    if data:
        print("Colonnes :", list(data[0].keys()))
        print("Exemple  :", data[0])
