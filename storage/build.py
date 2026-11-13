"""Build the tiny JVM metadata bridge inside project scratch; no service operations."""
import hashlib
import json
from pathlib import Path
import subprocess
import urllib.request
from storage.spark import PACKAGES


def main():
    import pyspark
    root = Path(__file__).resolve().parent.parent
    build = root / '.local-data' / 'm04-build'
    build.mkdir(parents=True, exist_ok=True)
    artifacts = []
    for coordinate in PACKAGES:
        group, name, version = coordinate.split(':')
        url = f'https://repo.maven.apache.org/maven2/{group.replace(".", "/")}/{name}/{version}/{name}-{version}.jar'
        destination = build / f'{name}-{version}.jar'
        if not destination.exists():
            with urllib.request.urlopen(url, timeout=60) as response, destination.open('wb') as target:
                while chunk := response.read(1048576):
                    target.write(chunk)
        # Publisher checksum must agree before compilation; never use a partial cached download.
        with urllib.request.urlopen(url + '.sha256', timeout=30) as response:
            expected = response.read().decode().split()[0]
        actual = hashlib.sha256(destination.read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(f'Artifact checksum mismatch: {destination.name}; remove corrupt build artifact explicitly')
        artifacts.append({'coordinate': coordinate, 'url': url, 'sha256': actual})
    jars = Path(pyspark.__file__).parent / 'jars'
    classes = build / 'classes'
    classes.mkdir(exist_ok=True)
    classpath = str(jars / '*') + ':' + str(build / '*')
    subprocess.run(['javac', '--release', '17', '-cp', classpath, '-d', str(classes),
                    str(root / 'storage/jvm/Commit.java')], check=True)
    jar = build / 'm04-commit.jar'
    subprocess.run(['jar', '--create', '--file', str(jar), '-C', str(classes), '.'], check=True)
    evidence = {'artifacts': artifacts, 'bridge_sha256': hashlib.sha256(jar.read_bytes()).hexdigest()}
    (build / 'artifacts.json').write_text(json.dumps(evidence, indent=2) + '\n')
    print('M04_COMMIT_JAR=' + str(jar))


if __name__ == '__main__':
    main()
