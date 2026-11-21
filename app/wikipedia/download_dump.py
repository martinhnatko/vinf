import hashlib #check downloaded files with md5
import json #read config and the dump file list
import time #wait before a retry

from pathlib import Path #paths relative to config.json
from urllib.request import Request, urlopen #http requests


#a generic name, Wikimedia asks automated clients to identify themselves
USER_AGENT = "VINF-student-project-wiki-dump-downloader"

#download in 8 MB blocks so the whole file is never in memory
BLOCK_SIZE = 8 * 1024 * 1024


def read_config():
    #config.json is one folder above this script
    config_path = Path(__file__).resolve().parent.parent / "config.json"
    with config_path.open(encoding="utf-8") as file:
        config = json.load(file)
    return config_path.parent, config


def fetch_json(url):
    request = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(request, timeout=60) as response:
        data = response.read()
    return json.loads(data)


def file_md5(path):
    #read the file in blocks and update the checksum
    checksum = hashlib.md5()
    with path.open("rb") as file:
        while True:
            block = file.read(BLOCK_SIZE)
            if not block:
                break
            checksum.update(block)
    return checksum.hexdigest()


def download_file(url, target_path):
    #write into a temporary file first, so a broken download is never used
    temp_path = target_path.with_name(target_path.name + ".download")
    request = Request(url, headers={"User-Agent": USER_AGENT})

    with urlopen(request, timeout=60) as response:
        with temp_path.open("wb") as file:
            while True:
                block = response.read(BLOCK_SIZE)
                if not block:
                    break
                file.write(block)

    return temp_path


def main():
    app_directory, config = read_config()
    snapshot = config["wiki_dump_snapshot"]
    output_directory = app_directory / config["wiki_dump_dir"]
    output_directory.mkdir(parents=True, exist_ok=True)

    #Wikimedia publishes the list of dump files with sizes and md5 checksums
    base_url = "https://dumps.wikimedia.org"
    status_url = base_url + "/enwiki/" + snapshot + "/dumpstatus.json"
    status = fetch_json(status_url)
    files = status["jobs"]["articlesmultistreamdump"]["files"]

    #keep only the article parts, not the separate index files
    names = []
    for name in files:
        if name.endswith(".bz2") and "index" not in name:
            names.append(name)
    names.sort()

    total_bytes = 0
    for name in names:
        total_bytes += files[name]["size"]
    print(f"[DUMP] {len(names)} parts, {total_bytes} B")

    #save the list, so the documentation can show where the data came from
    list_path = output_directory / "files.json"
    with list_path.open("w", encoding="utf-8") as file:
        json.dump(files, file, indent=2)

    #download one part after another, Wikimedia limits parallel connections
    done_bytes = 0
    for number, name in enumerate(names, start=1):
        info = files[name]
        target_path = output_directory / name

        #skip a part that is already downloaded and correct
        if target_path.exists() and target_path.stat().st_size == info["size"]:
            done_bytes += info["size"]
            print(f"[SKIP] {number}/{len(names)} {name}")
            continue

        attempts = 0
        while True:
            attempts += 1
            try:
                temp_path = download_file(base_url + info["url"], target_path)
            except OSError as error:
                print(f"[ERROR] {name}: {error}")
                if attempts >= 3:
                    raise
                time.sleep(30)
                continue

            #compare the checksum with the published value
            if file_md5(temp_path) == info["md5"]:
                temp_path.rename(target_path)
                break

            print(f"[BAD MD5] {name}, attempt {attempts}")
            temp_path.unlink()
            if attempts >= 3:
                raise SystemExit(f"Download failed: {name}")

        done_bytes += info["size"]
        percent = 100 * done_bytes / total_bytes
        print(f"[OK] {number}/{len(names)} {name} ({percent:.1f} %)")

    print(f"[DONE] {len(names)} parts -> {output_directory}")


if __name__ == "__main__":
    main()
