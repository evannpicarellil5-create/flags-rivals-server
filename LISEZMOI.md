# Serveur multijoueur Flags Rivals (Render)

Petit serveur Node.js qui relaie les salons du jeu (lobby, groupes, matchmaking, parties) en WebSocket.
Il accepte les connexions venant d'itch.io (`https://html-classic.itch.zone`, `https://*.itch.zone`, `https://*.itch.io`),
de claude.ai et de `localhost`.

## Déployer sur Render (une seule fois)

1. Mets ce dossier `serveur-render` dans un dépôt GitHub (les 4 fichiers à la racine du dépôt).
2. Sur https://dashboard.render.com : **New → Web Service** → choisis ce dépôt.
3. Réglages :
   - Runtime : **Node**
   - Build Command : `npm install`
   - Start Command : `npm start`
   - Instance : **Free**
4. Crée le service. Render te donne une adresse du type `https://flags-rivals-server.onrender.com`.
5. Vérifie : ouvre `https://TON-SERVICE.onrender.com/health` → tu dois voir `{"ok":true,...}`.

(Le fichier `render.yaml` permet aussi **New → Blueprint** avec les mêmes réglages.)

## Brancher le jeu

Dans le fichier du jeu, une seule ligne à changer :

```js
const NET_SERVER = 'wss://MON-SERVEUR.onrender.com';
```

Remplace `MON-SERVEUR` par le nom de ton service (garde `wss://`), puis renvoie `index.html` sur itch.io.

## Bon à savoir

- **Offre gratuite** : le serveur s'endort après 15 min sans joueur ; le premier joueur attend jusqu'à ~1 min
  (le jeu affiche « il peut mettre jusqu'à 1 minute à se réveiller » et réessaie tout seul).
- Autoriser un autre site : variable d'environnement `ALLOWED_ORIGINS` sur Render,
  ex. `https://mon-site.fr,https://autre-site.com`.
- Tester un autre serveur sans modifier le jeu : ajoute `?serveur=wss://autre-adresse` à l'adresse de la page.
