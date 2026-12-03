# Labo 07 – Réponse à la question 3

## Question 3

> Comment avez-vous implémenté la vérification du type d'utilisateur ? Illustrez avec des captures d'écran ou des extraits de code.

### 1. Le type arrive dans l'événement Kafka

Le Store Manager (`log430-labo5`, branche `labo7-a2-a3-users`) ajoute `user_type_id` dans les événements `UserCreated` et `UserDeleted` qu'il publie dans le topic `user-events`. Coolriel n'a donc pas besoin d'appeler le Store Manager ni sa base de données pour connaître le type : tout est déjà dans le message.

```json
{"event": "UserDeleted", "id": 7, "name": "Test Type2", "email": "type2@test.ca",
 "user_type_id": 2, "datetime": "2026-11-20 18:48:26.643892"}
```

### 2. Un module commun pour les types et les messages

Nous avons créé `src/handlers/user_types.py`, utilisé par les deux handlers. Il reprend les mêmes IDs que la table `user_types` du Store Manager (1 = Client, 2 = Employee, 3 = Manager) et associe un message de bienvenue et un message d'au revoir à chaque type :

```python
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
    CLIENT: "Nous supprimons votre compte à votre demande. Merci d'avoir été client de notre magasin. ...",
    EMPLOYEE: "Ton compte employé a été supprimé. Merci pour ton travail au sein de l'équipe et bonne continuation !",
    MANAGER: "Votre compte de directeur a été supprimé. Merci pour votre leadership et votre contribution au magasin.",
}
```

La vérification elle-même se fait dans `get_user_type()` :

```python
def get_user_type(event_data: Dict[str, Any]) -> int:
    """Return the user type of the event, or CLIENT if it is missing or unknown"""
    # Le Store Manager utilise Client (1) par défaut : on fait pareil si le type est absent ou invalide
    try:
        user_type_id = int(event_data.get('user_type_id', CLIENT))
    except (TypeError, ValueError):
        return CLIENT
    return user_type_id if user_type_id in WELCOME_MESSAGES else CLIENT
```

- Si `user_type_id` est absent (par exemple un ancien événement publié avant l'ajout des types, et relu grâce à la rétention Kafka), on utilise **Client**, la même valeur par défaut que `POST /users` dans le Store Manager.
- Si la valeur n'est pas un nombre (`"abc"`, `None`) ou n'est pas un type connu (`7`), on utilise aussi **Client**. Un événement mal formé ne fait donc pas planter le consommateur.

Nous avons choisi un dictionnaire plutôt qu'une suite de `if/elif` : ajouter un nouveau type revient à ajouter une entrée dans `WELCOME_MESSAGES` et `GOODBYE_MESSAGES`, sans toucher aux handlers.

### 3. Les templates reçoivent le message choisi

Dans `welcome_client_template.html` et `goodbye_client_template.html`, le paragraphe fixe a été remplacé par `{{message}}` :

```html
<h1>🎉 Bienvenu·e {{name}}!</h1>
<p>{{message}}</p>
```

Chaque handler choisit le message selon le type, puis le remplace dans le template comme les autres champs. Par exemple, dans `user_deleted_handler.py` (activité 2) :

```python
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
```

`user_created_handler.py` fait la même chose avec `WELCOME_MESSAGES` et `welcome_client_template.html`.

### 4. Tests

Nous avons ajouté deux tests dans `src/tests/test_handlers.py`, qui génèrent un courriel pour chaque type et vérifient que le bon message se trouve dans le HTML. Nous avons aussi corrigé `test_user_deleted_handler`, qui cherchait `welcome_999.html` au lieu de `goodbye_999.html`.

```python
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
```

```txt
$ python -m pytest src/tests -q
....                                                                     [100%]
4 passed
```
### 5. Vérification avec Kafka
Test avec Kafka : le Store Manager (`labo7-a2-a3-users`) et Coolriel tournent dans Docker. On crée un utilisateur de chaque type avec `POST /users` (`user_type_id` 1, 2 et 3), puis on supprime l'employé avec `DELETE /users/10`. Coolriel reçoit les 4 événements depuis le topic `user-events` et génère un courriel différent selon le type :

```txt
2026-11-29 22:32:39 - UserEventConsumer - INFO - Démarrer un consommateur : coolriel-group
2026-11-29 22:32:48 - UserEventConsumer - DEBUG - Evenement : UserCreated
2026-11-29 22:32:48 - Handler - DEBUG - Courriel HTML généré à Client Test (ID: 9, type: 1), output/welcome_9.html
2026-11-29 22:32:48 - UserEventConsumer - DEBUG - Evenement : UserCreated
2026-11-29 22:32:48 - Handler - DEBUG - Courriel HTML généré à Employe Test (ID: 10, type: 2), output/welcome_10.html
2026-11-29 22:32:48 - UserEventConsumer - DEBUG - Evenement : UserCreated
2026-11-29 22:32:48 - Handler - DEBUG - Courriel HTML généré à Directeur Test (ID: 11, type: 3), output/welcome_11.html
2026-11-29 22:32:51 - UserEventConsumer - DEBUG - Evenement : UserDeleted
2026-11-29 22:32:51 - Handler - DEBUG - Courriel HTML généré à Employe Test (ID: 10, type: 2), output/goodbye_10.html
```

Courriel de bienvenue généré pour l'employé (`output/welcome_10.html`), avec le message propre au type 2 :

![Courriel de bienvenue d'un employé](images/courriel-employe.png)
