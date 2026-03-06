"""
GitHub integration client for AIP
CAT-441
"""
import os
import asyncio
import httpx
import structlog
from pathlib import Path
from typing import Optional
from git import Repo

from utils.config import settings

logger = structlog.get_logger()


class GitHubClient:
    """Client for GitHub repository operations."""
    
    def __init__(self):
        self.token = settings.github_token
        self.cache_dir = Path(settings.repo_cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.logger = logger.bind(component="github_client")

    def extract_repo_name(self, repo_url: str) -> str:
        """Extract repository name from GitHub URL."""
        if repo_url.startswith("https://github.com/"):
            return repo_url.replace("https://github.com/", "").rstrip("/")
        elif repo_url.startswith("git@github.com:"):
            return repo_url.replace("git@github.com:", "").replace(".git", "")
        else:
            raise ValueError(f"Invalid GitHub URL format: {repo_url}")

    async def get_commit_sha(self, repo_url: str, branch: str) -> str:
        """Get the exact commit SHA for a branch."""
        repo_name = self.extract_repo_name(repo_url)
        url = f"https://api.github.com/repos/{repo_name}/branches/{branch}"
        
        headers = {
            "Authorization": f"token {self.token}",
            "Accept": "application/vnd.github.v3+json"
        }
        
        async with httpx.AsyncClient() as client:
            response = await client.get(url, headers=headers)
            response.raise_for_status()
            
            data = response.json()
            commit_sha = data["commit"]["sha"]
            
            self.logger.info(
                "Retrieved commit SHA",
                repo_name=repo_name,
                branch=branch,
                commit_sha=commit_sha[:8]
            )
            
            return commit_sha

    async def clone_repo(self, repo_name: str, commit_sha: str) -> Path:
        """Clone repository at specific commit SHA."""
        repo_path = self.cache_dir / repo_name.replace("/", "_") / commit_sha[:8]
        
        # Check if already cloned
        if repo_path.exists() and (repo_path / ".git").exists():
            self.logger.info(
                "Repository already cloned",
                repo_name=repo_name,
                commit_sha=commit_sha[:8],
                repo_path=str(repo_path)
            )
            return repo_path
        
        # Create parent directory
        repo_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Clone repository
        repo_url = f"https://{self.token}@github.com/{repo_name}.git"
        
        self.logger.info(
            "Cloning repository",
            repo_name=repo_name,
            commit_sha=commit_sha[:8]
        )
        
        # Use asyncio to run git clone in executor to avoid blocking
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            None,
            self._clone_repo_sync,
            repo_url,
            repo_path,
            commit_sha
        )
        
        self.logger.info(
            "Repository cloned successfully",
            repo_name=repo_name,
            commit_sha=commit_sha[:8],
            repo_path=str(repo_path)
        )
        
        return repo_path

    def _clone_repo_sync(self, repo_url: str, repo_path: Path, commit_sha: str):
        """Synchronous repository cloning."""
        # Shallow clone to specific commit
        repo = Repo.clone_from(
            repo_url,
            repo_path,
            depth=1,
            single_branch=True
        )
        
        # Checkout specific commit if different from HEAD
        if repo.head.commit.hexsha != commit_sha:
            # Fetch the specific commit if needed
            repo.git.fetch("origin", commit_sha)
            repo.git.checkout(commit_sha)

    def get_repo_path(self, repo_name: str, commit_sha: str) -> Path:
        """Get the path to a cached repository."""
        return self.cache_dir / repo_name.replace("/", "_") / commit_sha[:8]