from typing import List

import requests


class MockApiClient:
    def __init__(self, base_url: str = "") -> None:
        from tests.helpers.cluster import MOCK_API_URL
        base_url = base_url or MOCK_API_URL
        self.base_url = base_url.rstrip("/")

    def set_nodes(self, ips: List[str]) -> None:
        nodes = [
            {
                "ip": ip,
                "name": f"node-{ip.replace('.', '-')}",
                "ports": [],
            }
            for ip in ips
        ]
        self.set_nodes_full(nodes)

    def set_app_nodes(self, app_name: str, ips: List[str]) -> None:
        """Locations the mock answers for app_name alone, as for a second app beside the cluster's."""
        nodes = [{"ip": ip, "name": f"node-{ip.replace('.', '-')}", "ports": []} for ip in ips]
        response = requests.put(f"{self.base_url}/admin/app-nodes/{app_name}", json={"nodes": nodes}, timeout=10)
        response.raise_for_status()

    def set_nodes_full(self, nodes: list) -> None:
        response = requests.post(
            f"{self.base_url}/admin/set-nodes",
            json={"nodes": nodes},
            timeout=10,
        )
        response.raise_for_status()

    def get_nodes(self) -> list:
        response = requests.get(f"{self.base_url}/admin/state", timeout=10)
        response.raise_for_status()
        return response.json().get("nodes", [])

    def set_delay(self, ms: int) -> None:
        response = requests.post(
            f"{self.base_url}/admin/set-delay",
            json={"ms": ms},
            timeout=10,
        )
        response.raise_for_status()

    def set_spec_public(self, public: bool) -> None:
        """Serve the app's specification public (in the clear) or encrypted (enterprise)."""
        response = requests.post(f"{self.base_url}/admin/spec-public/{str(public).lower()}", timeout=10)
        response.raise_for_status()

    def set_spec_hash(self, spec_hash: str) -> None:
        """The hash of the update that gave the app its present specification."""
        requests.post(f"{self.base_url}/admin/spec-hash/{spec_hash}", timeout=10).raise_for_status()

    def set_instances(self, count: int) -> None:
        """How many instances the app's specification asks for."""
        requests.post(f"{self.base_url}/admin/instances/{count}", timeout=10).raise_for_status()

    def set_error(self, enabled: bool, status: int = 500) -> None:
        response = requests.post(
            f"{self.base_url}/admin/set-error",
            json={"enabled": enabled, "status": status},
            timeout=10,
        )
        response.raise_for_status()

    def reset(self) -> None:
        response = requests.post(f"{self.base_url}/admin/reset", timeout=10)
        response.raise_for_status()

    def health(self) -> bool:
        try:
            response = requests.get(f"{self.base_url}/health", timeout=5)
            response.raise_for_status()
        except requests.RequestException:
            return False
        return response.json().get("status") == "ok"
