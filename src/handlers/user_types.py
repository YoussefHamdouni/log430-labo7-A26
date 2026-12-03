"""
User types and personalized email messages
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""

from typing import Dict, Any

# Mêmes IDs que la table user_types du Store Manager (db-init/init.sql)
CLIENT = 1
EMPLOYEE = 2
MANAGER = 3

WELCOME_MESSAGES = {
    CLIENT: "Merci d'avoir visité notre magasin. Si vous avez des questions ou des problèmes concernant votre achat, n'hésitez pas à nous contacter.",
    EMPLOYEE: "Salut et bienvenue dans l'équipe ! Nous sommes ravis de t'accueillir parmi les employés du magasin.",
    MANAGER: "Bienvenue dans l'équipe de direction ! Nous sommes heureux de vous confier la gestion du magasin.",
}

GOODBYE_MESSAGES = {
    CLIENT: "Nous supprimons votre compte à votre demande. Merci d'avoir été client de notre magasin. Si jamais vous voulez créer un nouveau compte, n'hésitez pas à nous contacter.",
    EMPLOYEE: "Ton compte employé a été supprimé. Merci pour ton travail au sein de l'équipe et bonne continuation !",
    MANAGER: "Votre compte de directeur a été supprimé. Merci pour votre leadership et votre contribution au magasin.",
}


def get_user_type(event_data: Dict[str, Any]) -> int:
    """Return the user type of the event, or CLIENT if it is missing or unknown"""
    # Le Store Manager utilise Client (1) par défaut : on fait pareil si le type est absent ou invalide
    try:
        user_type_id = int(event_data.get('user_type_id', CLIENT))
    except (TypeError, ValueError):
        return CLIENT
    return user_type_id if user_type_id in WELCOME_MESSAGES else CLIENT