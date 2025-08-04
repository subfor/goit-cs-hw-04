import concurrent.futures
import os
import time
from collections import defaultdict
from pathlib import Path


def get_num_workers():
    """
    Повертає кількість воркерів для пулу процесів:
    - Використовує кількість ядер системи через os.cpu_count().
    - Якщо не визначено, повертає 1.
    """
    return os.cpu_count() or 1


def split_files_among_workers(file_paths, num_workers):
    """
    Розбиває список файлів на максимально рівні чанки.
    chunk_size = ceil(len(file_paths) / num_workers)
    """
    chunk_size = (len(file_paths) + num_workers - 1) // num_workers
    return [
        file_paths[i : i + chunk_size] for i in range(0, len(file_paths), chunk_size)
    ]


def process_task(files, keywords):
    """
    Кожен процес шукає ключові слова у своїй частині файлів.
    Повертає список пар (keyword, file_path), де слово знайдено.
    """
    result = []
    for file in files:
        try:
            with open(file, "r", encoding="utf-8") as f:
                content = f.read().lower()
                for keyword in keywords:
                    if keyword.lower() in content:
                        result.append((keyword, file))
        except Exception as e:
            print(f"Помилка читання {file}: {e}")
    return result


def main_thread_pool(file_paths, keywords, num_threads=None):
    """
    - Використовує ThreadPoolExecutor для багатопотокового підходу.
    - Ділить файли на чанки.
    - Запускає потоки.
    - Повертає словник {ключове_слово: [список_файлів]}
    """
    results = defaultdict(list)
    if not num_threads:
        num_threads = get_num_workers()
    start_time = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
        chunks = split_files_among_workers(file_paths, num_threads)
        futures = [
            executor.submit(process_task, chunk, keywords) for chunk in chunks if chunk
        ]
        for future in concurrent.futures.as_completed(futures):
            chunk_result = future.result()
            for keyword, file_path in chunk_result:
                results[keyword].append(file_path)
    delta_time = time.time() - start_time
    print(f"[Threading] Execution time: {delta_time:.4f} seconds")
    return results


def main_concurrent_process(file_paths, keywords, num_workers=None):
    """
    - Використовує ProcessPoolExecutor для багатопроцессорного підходу.
    - Ділить файли на чанки.
    - Запускає процеси.
    - Повертає словник {ключове_слово: [список_файлів]}
    """
    results = defaultdict(list)
    if not num_workers:
        num_workers = get_num_workers()
    start_time = time.time()
    with concurrent.futures.ProcessPoolExecutor(max_workers=num_workers) as executor:
        chunks = split_files_among_workers(file_paths, num_workers)
        # Створюємо процес лише для непорожніх чанків(якщо файлів меньше воркерів наприклад)
        futures = [
            executor.submit(process_task, chunk, keywords) for chunk in chunks if chunk
        ]
        # Збираємо результати по мірі завершення процесів
        for future in concurrent.futures.as_completed(futures):
            chunk_result = future.result()
            for keyword, file_path in chunk_result:
                results[keyword].append(file_path)
    delta_time = time.time() - start_time
    print(f"[Multiprocessing] Execution time: {delta_time:.4f} seconds")
    return results


if __name__ == "__main__":
    # 1. Знаходимо всі .txt файли у папці "files"
    file_paths = list(map(str, Path("files").glob("*.txt")))
    # 2. Ключові слова для пошуку
    keywords = ["python", "thread", "process"]

    if not file_paths:
        print("No input files found in the 'files' folder.")
    else:
        print("\n=== Multiprocessing (ProcessPoolExecutor) ===")
        results_proc = main_concurrent_process(file_paths, keywords)
        for kw, files in results_proc.items():
            print(f"{kw}: {files}")

        print("\n=== Multithreading (ThreadPoolExecutor) ===")
        results_thread = main_thread_pool(file_paths, keywords)
        for kw, files in results_thread.items():
            print(f"{kw}: {files}")
