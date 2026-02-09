import os
from pathlib import Path

def update_structure_phase6():
    project_root = Path("kalshi_autonomous_platform")
    
    # New Directories
    directories = [
        "app/core/observability",
        "deploy/prometheus",
        "deploy/grafana/provisioning/datasources",
    ]
    
    # New Files
    files = {
        # App Code
        "app/core/observability/__init__.py": "",
        "app/core/observability/metrics.py": "# Prometheus Metrics Registry\n",
        "app/core/observability/alerting.py": "# Async Webhook Alerter\n",
        "app/core/observability/server.py": "# Lightweight HTTP Admin Server\n",
        
        # Configs
        "deploy/prometheus/prometheus.yml": "",
        "deploy/grafana/provisioning/datasources/datasource.yml": ""
    }

    print(f"🚀 Upgrading Project for Phase 6 (Observability) at: {project_root}")
    
    if not project_root.exists():
        print("❌ Project root not found. Please run previous phases first.")
        return

    # Create Directories
    for d in directories:
        dir_path = project_root / d
        dir_path.mkdir(parents=True, exist_ok=True)
        if "deploy" not in d:
            (dir_path / "__init__.py").touch()

    # Create Files
    for file_path, content in files.items():
        full_path = project_root / file_path
        if not full_path.exists():
            with open(full_path, "w") as f:
                f.write(content)
            print(f"  ✅ Created: {file_path}")
        else:
            print(f"  ⚠️  Skipped (exists): {file_path}")

    print("\n🎉 Phase 6 Scaffolding Complete.")

if __name__ == "__main__":
    update_structure_phase6()