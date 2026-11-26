import os
import subprocess
import html
import tempfile
from PIL import Image

def render_cmd_image(prompt_type, cmd, out, title, output_png_path, width=1050):
    """
    Renders a single command and its output into a realistic dark terminal card.
    Strictly aligns prompts, commands, and outputs to the left padding boundary.
    """
    if prompt_type == 'mysql':
        prompt_html = '<span class="prompt-mysql">mysql&gt;</span> '
    elif prompt_type == 'grunt':
        prompt_html = '<span class="prompt-grunt">grunt&gt;</span> '
    elif prompt_type == 'pig':
        prompt_html = '<span class="prompt-user">hadoop@pig</span>:<span class="prompt-dir">/donnees</span>$ '
    elif prompt_type == 'sqoop':
        prompt_html = '<span class="prompt-user">hadoop@sqoop</span>:<span class="prompt-dir">/tmp</span>$ '
    elif prompt_type == 'namenode':
        prompt_html = '<span class="prompt-user">hadoop@namenode</span>:<span class="prompt-dir">/</span>$ '
    elif prompt_type == 'airflow':
        prompt_html = '<span class="prompt-user">airflow@airflow</span>:<span class="prompt-dir">/opt/airflow</span>$ '
    elif prompt_type == 'python':
        prompt_html = '<span class="prompt-host">swirx@linux</span>:<span class="prompt-dir">~/airflow</span>$ '
    elif prompt_type == 'host':
        prompt_html = '<span class="prompt-host">swirx@linux</span>:<span class="prompt-dir">~/tp</span>$ '
    elif prompt_type == 'powershell':
        prompt_html = '<span class="prompt-ps">PS C:\\hadoop-ventes&gt;</span> '
    else:
        prompt_html = f'<span class="prompt-user">{html.escape(prompt_type)}</span>$ '

    cmd_escaped = html.escape(cmd)
    out_escaped = html.escape(out).strip()

    # Zero unwanted whitespace between elements
    body_html = f'<div class="cmd-line"><span class="prompt">{prompt_html}</span><span class="command">{cmd_escaped}</span></div>'
    if out_escaped:
        body_html += f'<div class="output">{out_escaped}</div>'

    html_template = f'''<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<style>
* {{
    box-sizing: border-box;
    margin: 0;
    padding: 0;
}}
html, body {{
    background: transparent;
    margin: 0;
    padding: 0;
    font-family: 'DejaVu Sans Mono', 'Fira Code', 'Courier New', monospace;
    display: inline-block;
    width: {width}px;
}}
.terminal-window {{
    background: #0d1117;
    border-radius: 8px;
    border: 1px solid #30363d;
    overflow: hidden;
    margin: 0;
    padding: 0;
    display: block;
    width: 100%;
}}
.terminal-header {{
    background: #161b22;
    padding: 8px 14px;
    display: flex;
    align-items: center;
    border-bottom: 1px solid #30363d;
}}
.terminal-buttons {{
    display: flex;
    gap: 7px;
}}
.btn {{
    width: 12px;
    height: 12px;
    border-radius: 50%;
    display: inline-block;
}}
.btn-close {{ background: #ff5f56; border: 1px solid #e0443e; }}
.btn-min {{ background: #ffbd2e; border: 1px solid #dea123; }}
.btn-max {{ background: #27c93f; border: 1px solid #1aab29; }}
.terminal-title {{
    flex: 1;
    text-align: center;
    color: #8b949e;
    font-size: 12px;
    font-family: 'DejaVu Sans', sans-serif;
    font-weight: 500;
    margin-right: 50px;
}}
.terminal-body {{
    padding: 14px 16px;
    color: #c9d1d9;
    font-size: 13px;
    line-height: 1.45;
    text-align: left;
}}
.cmd-line {{
    margin: 0;
    padding: 0;
    text-align: left;
    white-space: pre-wrap;
    word-break: break-all;
}}
.prompt {{
    font-weight: bold;
    user-select: none;
}}
.prompt-user {{ color: #58a6ff; }}
.prompt-host {{ color: #3fb950; }}
.prompt-dir {{ color: #bc8cff; }}
.prompt-mysql {{ color: #d29922; }}
.prompt-grunt {{ color: #d29922; }}
.prompt-ps {{ color: #58a6ff; }}
.command {{
    color: #f0f6fc;
    font-weight: 600;
}}
.output {{
    color: #c9d1d9;
    margin-top: 8px;
    margin-bottom: 0;
    white-space: pre-wrap;
    word-break: break-all;
    text-align: left;
}}
</style>
</head>
<body>
<div class="terminal-window" id="card">
    <div class="terminal-header">
        <div class="terminal-buttons">
            <span class="btn btn-close"></span>
            <span class="btn btn-min"></span>
            <span class="btn btn-max"></span>
        </div>
        <div class="terminal-title">{html.escape(title)}</div>
    </div>
    <div class="terminal-body">{body_html}</div>
</div>
</body>
</html>'''

    with tempfile.NamedTemporaryFile('w', suffix='.html', delete=False) as f:
        f.write(html_template)
        temp_html = f.name

    try:
        temp_png = temp_html + '.png'
        cmd_run = [
            'chromium',
            '--headless',
            '--no-sandbox',
            '--disable-gpu',
            '--user-data-dir=/tmp/chromium_chrome_terminal',
            '--default-background-color=00000000',
            f'--screenshot={temp_png}',
            f'--window-size={width+30},2000',
            f'file://{temp_html}'
        ]
        res = subprocess.run(cmd_run, capture_output=True, text=True)
        if res.returncode != 0:
            raise RuntimeError(f"Chromium failed: {res.stderr}")

        im = Image.open(temp_png)
        bbox = im.getbbox()
        if bbox:
            cropped = im.crop((0, 0, width, bbox[3] + 2))
        else:
            cropped = im

        os.makedirs(os.path.dirname(os.path.abspath(output_png_path)), exist_ok=True)
        cropped.save(output_png_path)
    finally:
        if os.path.exists(temp_html):
            os.remove(temp_html)
        if os.path.exists(temp_png):
            os.remove(temp_png)

def batch_render_commands(command_list, output_dir):
    """
    Renders a list of command tuples:
    [(filename, prompt_type, command, output, title), ...]
    """
    os.makedirs(output_dir, exist_ok=True)
    for filename, ptype, cmd, out, title in command_list:
        path = os.path.join(output_dir, filename)
        render_cmd_image(ptype, cmd, out, title, path)
        print(f"Rendered: {filename}")
