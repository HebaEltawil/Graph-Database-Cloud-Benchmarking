import os
import urllib.request
import zipfile


DATA_URL = "https://files.grouplens.org/datasets/movielens/ml-100k.zip"
RAW_DIR = os.path.join("data", "raw")
EXTRACT_DIR = os.path.join("data", "extracted")
ZIP_FILE_PATH = os.path.join(RAW_DIR, "ml-100k.zip")


def create_directories_structure():
    directories = [
        RAW_DIR,
        EXTRACT_DIR,
        "src",
        "results",
        os.path.join("src", "other_dbs"),
    ]
    for directory in directories:
        if not os.path.exists(directory):
            os.makedirs(directory)
            print(f"Created directory: {directory}")

def download_data():
    if os.path.exists(ZIP_FILE_PATH):
        print(f"Data already downloaded at {ZIP_FILE_PATH}.")
        return

    print(f"Downloading data from {DATA_URL}...")
    try:
        urllib.request.urlretrieve(DATA_URL, ZIP_FILE_PATH)
        print(f"Data downloaded and saved to {ZIP_FILE_PATH}.")
    except Exception as e:
        print(f"Error occurred while downloading data: {e}")

def extract_data():
    if not os.path.exists(ZIP_FILE_PATH):
        print(f"Zip file not found at {ZIP_FILE_PATH}. Please download the data first.")
        return

    print(f"Extracting data from {ZIP_FILE_PATH} to {EXTRACT_DIR}...")
    try:
        with zipfile.ZipFile(ZIP_FILE_PATH, 'r') as zip_ref:
            zip_ref.extractall(EXTRACT_DIR)
        print(f"Data extracted to {EXTRACT_DIR}.")
    except Exception as e:
        print(f"Error occurred while extracting data: {e}")

if __name__ == "__main__":
    create_directories_structure()
    download_data()
    extract_data()