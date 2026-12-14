"""Build and execute the notebook from the project folder."""
from pathlib import Path
import sys
import time

import nbformat
from nbclient import NotebookClient
from jupyter_client import KernelManager

from notebook_content import build_notebook
from presentation_materials import finalize

ROOT = Path(__file__).resolve().parents[1]
DEST = ROOT / 'notebooks' / 'Taxi_Final_Project.ipynb'


def show_cell(cell, cell_index, **kwargs):
    if cell.cell_type == 'code':
        print(f'\nRunning cell {cell_index}:\n{cell.source}', flush=True)


def show_output(cell, cell_index, **kwargs):
    for output in cell.get('outputs', []):
        if output.output_type == 'stream':
            print(output.text, flush=True)
        elif 'image/png' in output.get('data', {}):
            print('[Chart saved in notebook]', flush=True)
        elif 'text/plain' in output.get('data', {}):
            print(output.data['text/plain'], flush=True)


def main():
    notebook = build_notebook()
    notebook.metadata.language_info['version'] = sys.version.split()[0]
    DEST.parent.mkdir(exist_ok=True)
    nbformat.write(notebook, DEST)
    manager = KernelManager(kernel_name='python3')
    manager.kernel_spec.argv[0] = sys.executable
    start = time.perf_counter()
    try:
        NotebookClient(
            notebook,
            km=manager,
            timeout=600,
            resources={'metadata': {'path': str(ROOT)}},
            on_cell_start=show_cell,
            on_cell_executed=show_output,
        ).execute(cwd=str(ROOT))
    finally:
        nbformat.write(notebook, DEST)
        if manager.has_kernel:
            manager.shutdown_kernel(now=True)
    finalize(ROOT)
    print(f'Notebook completed in {time.perf_counter() - start:.2f} seconds.', flush=True)
    print('Saved:', DEST, flush=True)


if __name__ == '__main__':
    main()
