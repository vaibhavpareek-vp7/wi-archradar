#!/usr/bin/env python3
"""
Startup script for AIP
CAT-441
"""
import uvicorn
from utils.logging import configure_logging


def main():
    """Main entry point for AIP service."""
    # Configure logging
    configure_logging()
    
    # Start the server
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,  # Remove in production
        log_config=None  # Use our custom logging
    )


if __name__ == "__main__":
    main()