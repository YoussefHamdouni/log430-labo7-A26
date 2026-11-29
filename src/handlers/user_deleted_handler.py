"""
Handler: User Deleted
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""

import os
from datetime import datetime
from pathlib import Path
from handlers.base import EventHandler
from handlers.user_types import GOODBYE_MESSAGES, get_user_type
from typing import Dict, Any

class UserDeletedHandler(EventHandler):
    """Handles UserDeleted events"""
    
    def __init__(self, output_dir: str = "output"):
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)
        super().__init__()
    
    def get_event_type(self) -> str:
        """Return the event type this handler processes"""
        return "UserDeleted"
    
    def handle(self, event_data: Dict[str, Any]) -> None:
        """Create an HTML email based on user deletion data"""
        user_id = event_data.get('id')
        name = event_data.get('name')
        email = event_data.get('email')
        # Date de suppression envoyée par le Store Manager (ou maintenant, si elle est absente)
        deletion_date = event_data.get('datetime') or str(datetime.now())

        # Le message dépend du type d'utilisateur (1 = Client, 2 = Employee, 3 = Manager)
        user_type_id = get_user_type(event_data)
        message = GOODBYE_MESSAGES[user_type_id]

        current_file = Path(__file__)
        project_root = current_file.parent.parent
        with open(project_root / "templates" / "goodbye_client_template.html", 'r', encoding='utf-8') as file:
            html_content = file.read()
            html_content = html_content.replace("{{user_id}}", str(user_id))
            html_content = html_content.replace("{{name}}", name)
            html_content = html_content.replace("{{email}}", email)
            html_content = html_content.replace("{{deletion_date}}", deletion_date)
            html_content = html_content.replace("{{message}}", message)

        filename = os.path.join(self.output_dir, f"goodbye_{user_id}.html")
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(html_content)

        self.logger.debug(f"Courriel HTML généré à {name} (ID: {user_id}, type: {user_type_id}), {filename}")