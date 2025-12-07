#!/usr/bin/env python3
"""
Загрузка датасетов в HDFS через Docker контейнер.

Использование:
  python scripts/upload_to_hdfs_docker.py
"""
import subprocess
import os
import sys
from pathlib import Path


def run_docker_command(cmd, check=True):
    """Выполнить команду в Docker контейнере."""
    full_cmd = ['docker', 'exec', 'hadoop-single-node'] + cmd
    try:
        result = subprocess.run(full_cmd, capture_output=True, text=True, check=check)
        return result.stdout, result.stderr, result.returncode
    except subprocess.CalledProcessError as e:
        return e.stdout, e.stderr, e.returncode
    except FileNotFoundError:
        print("[ERROR] Docker не найден. Убедитесь, что Docker установлен и запущен.")
        sys.exit(1)


def check_container_running():
    """Проверить, запущен ли контейнер."""
    result = subprocess.run(['docker', 'ps', '--filter', 'name=hadoop-single-node', '--format', '{{.Names}}'],
                           capture_output=True, text=True)
    return 'hadoop-single-node' in result.stdout


def wait_for_hdfs(max_wait=60):
    """Подождать, пока HDFS станет доступен."""
    import time
    print("Ожидание инициализации HDFS...")
    for i in range(max_wait):
        stdout, stderr, code = run_docker_command(['hdfs', 'dfs', '-ls', '/'], check=False)
        if code == 0:
            print("[OK] HDFS доступен")
            return True
        time.sleep(2)
        if i % 10 == 0:
            print(f"  Ожидание... ({i}/{max_wait} сек)")
    print("[ERROR] HDFS не доступен после ожидания")
    return False


def upload_dataset(local_path, hdfs_path, dataset_name):
    """Загрузить датасет в HDFS."""
    local = Path(local_path)
    if not local.exists():
        print(f"[SKIP] {dataset_name}: локальная директория не найдена - {local_path}")
        return False
    
    print(f"\n[{dataset_name}] Загрузка...")
    print(f"  Из: {local_path}")
    print(f"  В:  {hdfs_path}")
    
    # Создать директорию в HDFS
    stdout, stderr, code = run_docker_command(['hdfs', 'dfs', '-mkdir', '-p', hdfs_path], check=False)
    if code != 0 and 'already exists' not in stderr.lower():
        print(f"[WARNING] Не удалось создать директорию {hdfs_path}: {stderr}")
    
    # Скопировать данные во временную директорию в контейнере
    temp_dir = f"/tmp/{dataset_name}"
    print(f"  Копирование в контейнер: {temp_dir}")
    
    # Использовать docker cp для копирования данных
    cp_cmd = ['docker', 'cp', str(local), 'hadoop-single-node:' + temp_dir]
    result = subprocess.run(cp_cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"[ERROR] Не удалось скопировать данные в контейнер: {result.stderr}")
        return False
    
    # Загрузить данные в HDFS из временной директории
    print(f"  Загрузка в HDFS: {hdfs_path}")
    stdout, stderr, code = run_docker_command(['hdfs', 'dfs', '-put', '-f', f'{temp_dir}/*', hdfs_path], check=False)
    
    if code == 0:
        print(f"[OK] {dataset_name} загружен успешно")
        # Очистить временную директорию
        run_docker_command(['rm', '-rf', temp_dir], check=False)
        return True
    else:
        print(f"[ERROR] Ошибка при загрузке {dataset_name}: {stderr}")
        # Попробовать другой метод - загружать файлы по одному
        return upload_dataset_files_one_by_one(temp_dir, hdfs_path, dataset_name)


def upload_dataset_files_one_by_one(temp_dir, hdfs_path, dataset_name):
    """Загрузить файлы датасета по одному (для больших файлов)."""
    print(f"  Попытка загрузки файлов по одному...")
    
    # Получить список файлов во временной директории
    stdout, stderr, code = run_docker_command(['find', temp_dir, '-type', 'f'], check=False)
    if code != 0:
        print(f"[ERROR] Не удалось получить список файлов: {stderr}")
        return False
    
    files = [f.strip() for f in stdout.split('\n') if f.strip()]
    uploaded = 0
    failed = 0
    
    for file_path in files:
        # Вычислить относительный путь
        rel_path = file_path.replace(temp_dir + '/', '')
        hdfs_file_path = f"{hdfs_path}/{rel_path}"
        
        # Создать родительскую директорию в HDFS
        hdfs_parent = '/'.join(hdfs_file_path.split('/')[:-1])
        if hdfs_parent:
            run_docker_command(['hdfs', 'dfs', '-mkdir', '-p', hdfs_parent], check=False)
        
        # Загрузить файл
        stdout, stderr, code = run_docker_command(['hdfs', 'dfs', '-put', '-f', file_path, hdfs_file_path], check=False)
        if code == 0:
            uploaded += 1
            if uploaded % 10 == 0:
                print(f"    Загружено: {uploaded} файлов...")
        else:
            failed += 1
            if failed <= 5:  # Показать только первые 5 ошибок
                print(f"    [ERROR] Не удалось загрузить {rel_path}: {stderr[:100]}")
    
    print(f"  Загружено: {uploaded} файлов, ошибок: {failed}")
    
    # Очистить временную директорию
    run_docker_command(['rm', '-rf', temp_dir], check=False)
    
    return failed == 0


def main():
    """Основная функция."""
    print("=" * 60)
    print("Загрузка датасетов в HDFS через Docker")
    print("=" * 60)
    
    # Проверить, запущен ли контейнер
    if not check_container_running():
        print("[ERROR] Контейнер hadoop-single-node не запущен")
        print("  Запустите: docker-compose up -d hadoop")
        return 1
    
    print("[OK] Контейнер запущен")
    
    # Подождать инициализации HDFS
    if not wait_for_hdfs():
        return 1
    
    # Определить локальную директорию проекта
    script_dir = Path(__file__).parent
    project_root = script_dir.parent
    local_base = project_root
    
    # Датысеты для загрузки
    datasets = {
        'MIND': {
            'local': local_base / 'MIND',
            'hdfs': '/datasets/MIND'
        },
        'globo': {
            'local': local_base / 'globo',
            'hdfs': '/datasets/globo'
        },
        'adressa': {
            'local': local_base / 'adressa',
            'hdfs': '/datasets/adressa'
        }
    }
    
    # Загрузить датасеты
    results = {}
    for name, paths in datasets.items():
        results[name] = upload_dataset(str(paths['local']), paths['hdfs'], name)
    
    # Итоги
    print("\n" + "=" * 60)
    print("Итоги загрузки:")
    print("=" * 60)
    success_count = sum(1 for v in results.values() if v)
    for name, success in results.items():
        status = "[OK]" if success else "[ERROR]"
        print(f"{status} {name}")
    print(f"\nЗагружено успешно: {success_count}/{len(datasets)} датасетов")
    
    # Проверить результат
    print("\nПроверка загруженных данных в HDFS:")
    for name, paths in datasets.items():
        stdout, stderr, code = run_docker_command(['hdfs', 'dfs', '-ls', paths['hdfs']], check=False)
        if code == 0:
            file_count = len([l for l in stdout.split('\n') if l.strip() and not l.startswith('Found')])
            print(f"  {name}: {file_count} элементов")
        else:
            print(f"  {name}: не найден")
    
    return 0 if success_count == len(datasets) else 1


if __name__ == '__main__':
    sys.exit(main())

