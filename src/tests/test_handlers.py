"""
Tests for Coolriel
SPDX - License - Identifier: LGPL - 3.0 - or -later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from datetime import datetime
from os.path import exists
from handlers.user_created_handler import UserCreatedHandler
from handlers.user_deleted_handler import UserDeletedHandler


def test_user_created_handler():
    user_creation = UserCreatedHandler()
    mock_event = {
        "id": 998,
        "name": 'Joanne Test',
        "email": 'joannetest@example.com',
        "datetime": str(datetime.now())
    }
    user_creation.handle(mock_event)
    file_exists = exists("output/welcome_998.html")
    assert file_exists == True

def test_user_deleted_handler():
    user_deletion = UserDeletedHandler()
    mock_event = {
        "id": 999,
        "name": 'Joe Test',
        "email": 'joetest@example.com',
        "datetime": str(datetime.now())
    }
    user_deletion.handle(mock_event)
    file_exists = exists("output/goodbye_999.html")
    assert file_exists == True

def test_welcome_message_depends_on_user_type():
    user_creation = UserCreatedHandler()
    for user_id, user_type_id, expected in [(901, 1, "Merci d'avoir visité notre magasin"),
                                            (902, 2, "Salut et bienvenue dans l'équipe !"),
                                            (903, 3, "Bienvenue dans l'équipe de direction !")]:
        user_creation.handle({
            "id": user_id,
            "name": 'Test Type',
            "email": f'type{user_type_id}@example.com',
            "user_type_id": user_type_id,
            "datetime": str(datetime.now())
        })
        with open(f"output/welcome_{user_id}.html", encoding='utf-8') as f:
            assert expected in f.read()

def test_goodbye_message_depends_on_user_type():
    user_deletion = UserDeletedHandler()
    for user_id, user_type_id, expected in [(911, 1, "Merci d'avoir été client"),
                                            (912, 2, "Merci pour ton travail au sein de l'équipe"),
                                            (913, 3, "Merci pour votre leadership")]:
        user_deletion.handle({
            "id": user_id,
            "name": 'Test Type',
            "email": f'type{user_type_id}@example.com',
            "user_type_id": user_type_id,
            "datetime": str(datetime.now())
        })
        with open(f"output/goodbye_{user_id}.html", encoding='utf-8') as f:
            assert expected in f.read()