# TP2 : Couche DB et MapReduce

## Introduction

Ce TP porte sur les bases de données NoSQL orientées documents et sur le modèle MapReduce. Il se déroule en trois parties :

1. **Prise en main de CouchDB** : installation, insertion et lecture de documents via son API REST.
2. **MapReduce dans CouchDB** : création et interrogation d'une vue à partir d'une fonction `map` et d'une fonction `reduce`.
3. **MapReduce dans MongoDB** : quinze questions sur une collection de films, résolues avec `db.collection.mapReduce()`.

Les services sont exécutés dans des conteneurs Docker, ce qui évite d'installer les SGBD sur la machine.

---

## Partie 1 : Prise en main de CouchDB

### 1.1 Présentation

CouchDB est un SGBD NoSQL de type documentaire. Il stocke des documents au format JSON et expose ses fonctionnalités sous forme d'API REST : chaque opération est une requête HTTP.

Les opérations CRUD correspondent aux verbes HTTP suivants :

| Opération | Verbe HTTP | Exemple |
|---|---|---|
| Créer une base ou un document | `PUT` ou `POST` | `PUT /films` |
| Lire | `GET` | `GET /films/inception` |
| Mettre à jour | `PUT` avec `_rev` | `PUT /films/inception` |
| Supprimer | `DELETE` avec `_rev` | `DELETE /films/inception?rev=...` |

Comme la plupart des bases NoSQL, CouchDB n'impose pas de schéma : deux documents d'une même base peuvent avoir des champs différents.

### 1.2 Installation avec Docker

CouchDB est lancé dans un conteneur, avec un volume nommé pour conserver les données :

```bash
docker run -d --name couchdb \
  -p 5984:5984 \
  -e COUCHDB_USER=admin \
  -e COUCHDB_PASSWORD=motdepasse \
  -v couchdb_data:/opt/couchdb/data \
  couchdb:3
```

- `-d` lance le conteneur en arrière-plan.
- `-p 5984:5984` expose le port de CouchDB sur la machine hôte.
- `-v couchdb_data:/opt/couchdb/data` stocke les données dans un volume, qui survit à l'arrêt ou à la suppression du conteneur.

Gestion du conteneur :

```bash
docker start couchdb
docker stop couchdb
```

### 1.3 Outils de communication

- **Fauxton**, l'interface graphique intégrée, accessible sur `http://localhost:5984/_utils`.
- **curl**, utilisé pour toutes les commandes de ce TP.
- **Postman** ou un équivalent, pour tester les requêtes HTTP.

### 1.4 Création de la base et insertion de documents

Création de la base `films` :

```bash
curl -X PUT http://admin:motdepasse@localhost:5984/films
```

Insertion d'un document avec un identifiant choisi :

```bash
curl -X PUT http://admin:motdepasse@localhost:5984/films/inception \
  -H "Content-Type: application/json" \
  -d '{"titre": "Inception", "annee": 2010}'
```

Insertion depuis un fichier JSON. Avec `POST`, CouchDB génère l'identifiant :

```bash
curl -X POST http://admin:motdepasse@localhost:5984/films \
  -H "Content-Type: application/json" \
  --data-binary @film.json
```

Insertion d'une collection de documents avec `_bulk_docs`. Le fichier doit avoir la forme `{"docs": [...]}` :

```bash
curl -X POST http://admin:motdepasse@localhost:5984/films/_bulk_docs \
  -H "Content-Type: application/json" \
  --data-binary @films_couchdb.json
```

### 1.5 Lecture de documents

```bash
curl http://admin:motdepasse@localhost:5984/films/inception
curl "http://admin:motdepasse@localhost:5984/films/_all_docs?include_docs=true"
```

### 1.6 Identifiants et révisions

- `_id` identifie le document. S'il n'est pas fourni avec `POST`, CouchDB en génère un automatiquement.
- `_rev` est le numéro de révision, attribué à chaque création ou modification. Pour modifier ou supprimer un document, il faut fournir sa `_rev` courante. Sinon, CouchDB renvoie une erreur `409 Conflict`.

Exemple de mise à jour : on lit la `_rev` du document, puis on envoie la modification avec cette valeur.

```bash
curl http://admin:motdepasse@localhost:5984/films/inception
# récupérer la valeur de "_rev", par exemple 1-abc123

curl -X PUT http://admin:motdepasse@localhost:5984/films/inception \
  -H "Content-Type: application/json" \
  -d '{"_rev": "1-abc123", "titre": "Inception", "annee": 2010, "note": 8.8}'
```

---

## Partie 2 : MapReduce dans CouchDB

### 2.1 Principe

MapReduce calcule des résultats sur un grand volume de documents en deux étapes :

1. **Map** : une fonction parcourt chaque document et émet zéro, une ou plusieurs paires `(clé, valeur)` avec `emit(clé, valeur)`.
2. **Reduce** : pour chaque clé, les valeurs émises sont combinées en un résultat unique.

Dans CouchDB, les documents sont indépendants, donc ils peuvent être traités séparément, ce qui permet le parallélisme. Les paires émises sont triées par clé dans un index. La fonction `reduce` est facultative et plusieurs fonctions prédéfinies existent : `_sum`, `_count` et `_stats`.

### 2.2 Exemple : nombre de films par année

Fonction `map` :

```javascript
function (doc) {
  emit(doc.year, doc.title);
}
```

Chaque document produit un couple `(année, titre)`. Dans Fauxton, les couples apparaissent triés par année.

Fonction `reduce` :

```javascript
_count
```

### 2.3 Création de la vue

Les vues sont regroupées dans un document de design, ici `demoMapReduce` :

```bash
curl -X PUT http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce \
  -H "Content-Type: application/json" \
  -d '{
    "views": {
      "films_par_annee": {
        "map": "function (doc) { emit(doc.year, doc.title); }",
        "reduce": "_count"
      }
    }
  }'
```

### 2.4 Interrogation de la vue

```bash
# paires émises, sans réduction, triées par année
curl "http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce/_view/films_par_annee?reduce=false"

# nombre de films par année
curl "http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce/_view/films_par_annee?group=true"

# nombre de films pour une année précise
curl "http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce/_view/films_par_annee?key=2010&group=true"

# nombre de films sur une plage d'années
curl "http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce/_view/films_par_annee?startkey=2000&endkey=2010&group=true"

# nombre total de films
curl "http://admin:motdepasse@localhost:5984/films/_design/demoMapReduce/_view/films_par_annee"
```

Remarque : la fonction `reduce` `function (keys, values) { return values.length; }` ne peut pas être utilisée telle quelle. Lors d'un *rereduce*, `values` contient des résultats intermédiaires déjà comptés, et non des valeurs brutes. `_count` évite ce problème.

---

## Partie 3 : MapReduce avec MongoDB

### 3.1 Méthode et environnement

MongoDB est lancé dans un conteneur Docker, puis les requêtes sont exécutées dans `mongosh` sur la base `lesfilms`. Les résultats sont affichés dans le terminal grâce à l'option `{ out: { inline: 1 } }`.

La fonction `db.collection.mapReduce(map, reduce, options)` prend trois arguments :

- **map** est exécutée pour chaque document. `this` désigne le document en cours, et `emit(clé, valeur)` produit une paire.
- **reduce** reçoit une clé et la liste des valeurs émises pour cette clé, puis renvoie un seul résultat.
- **options** contient le filtre, la destination du résultat ou la fonction `finalize`.

Deux règles guident l'écriture des requêtes :

- La valeur renvoyée par `reduce` doit avoir la même forme que les valeurs émises par `map`, car MongoDB peut la rappeler sur ses propres résultats intermédiaires.
- Les moyennes ne se calculent pas comme une moyenne de moyennes : on additionne les notes et leur nombre, puis on divise dans `finalize`.

La structure des documents est la suivante :

- `title` : titre du film.
- `year` : année de sortie.
- `genre` : genre, parfois sous forme de chaîne et parfois sous forme de tableau.
- `director` : objet avec `first_name` et `last_name`.
- `actors` : tableau d'objets avec `first_name` et `last_name`.
- `grades` : tableau d'objets `{ note, grade }`.

Remarque : `mapReduce` est déprécié depuis MongoDB 5.0, au profit de l'agrégation. Il reste fonctionnel dans la version utilisée et il est demandé par le TP.

---

### Question 1 : nombre total de films

**Méthode** : toutes les paires émises ont la même clé `"total"`, donc `reduce` additionne les `1`.

```javascript
db.films.mapReduce(
  function () {
    emit("total", 1);
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
)
```

**Résultat** : la collection contient **278 films**.

```javascript
{ results: [ { _id: 'total', value: 278 } ], ok: 1 }
```

---

### Question 2 : nombre de films par genre

**Méthode** : chaque genre d'un film produit une paire `(genre, 1)`. Certains films ayant plusieurs genres, le champ est normalisé en tableau avant la boucle. Un film sans genre est ignoré.

```javascript
db.films.mapReduce(
  function () {
    if (!this.genre) return;
    var genres = Array.isArray(this.genre) ? this.genre : [this.genre];
    genres.forEach(function (genre) {
      emit(genre, 1);
    });
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
)
```

**Résultat (extrait)** :

| Genre | Films |
|---|---|
| Drame | 96 |
| Action | 36 |
| Crime | 29 |
| Aventure | 22 |
| Comédie | 25 |
| Thriller | 10 |

Remarque : la collection mélange des libellés en français et en anglais (`Comédie` et `Comedy`, `Drame` et `Drama`, `Science-Fiction` et `Science Fiction`). Les genres ne sont pas normalisés, ce qui disperse certains comptes entre plusieurs clés.

---

### Question 3 : nombre de films par réalisateur

**Méthode** : le nom complet du réalisateur sert de clé, et chaque film émet `1`.

```javascript
db.films.mapReduce(
  function () {
    if (!this.director) return;
    var full_name = this.director.first_name + " " + this.director.last_name;
    emit(full_name, 1);
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
)
```

**Résultat (extrait)** : `Alfred Hitchcock` : 10 films, `Steven Spielberg` : 13 films, `Stanley Kubrick` : 7 films, `Christopher Nolan` : 7 films.

---

### Question 4 : nombre d'acteurs uniques

**Méthode** : chaque acteur de chaque film émet `(nom complet, 1)`. Les acteurs apparaissant dans plusieurs films sont regroupés sous la même clé. Le nombre d'acteurs distincts est donc le nombre de lignes du résultat.

```javascript
db.films.mapReduce(
  function () {
    if (!this.actors) return;
    this.actors.forEach(function (acteur) {
      var nom = acteur.first_name + " " + acteur.last_name;
      emit(nom, 1);
    });
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
).results.length
```

**Résultat** : **1210 acteurs différents**.

---

### Question 5 : nombre de films par année de sortie

**Méthode** : chaque film émet `(année, 1)`, puis `reduce` additionne les `1` par année. Le résultat est trié par année pour la lecture.

```javascript
db.films.mapReduce(
  function () {
    if (this.year === undefined) return;
    emit(this.year, 1);
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
).results.sort(function (a, b) { return a._id - b._id; })
```

**Résultat (extrait)** : `1979` : 7 films, `2018` : 8 films, `2019` : 10 films, `1980` : 8 films.

> **À vérifier** : le fichier de travail contient, sous la question 5, le code de la question 4 (émission des noms d'acteurs). La sortie présentée correspond à un comptage par année. Le code ci-dessus est celui qui produit ce résultat. Relance-le et compare avec la sortie avant de rendre le rapport.

---

### Question 6 : note moyenne par film

**Méthode** : `map` calcule la moyenne des notes du film et l'émet avec son titre. Chaque titre ne produit qu'une seule valeur, donc `reduce` renvoie la première.

```javascript
db.films.mapReduce(
  function () {
    if (!this.grades || this.grades.length === 0) return;
    var somme = 0;
    this.grades.forEach(function (grade) {
      somme += grade.note;
    });
    var note = somme / this.grades.length;
    emit(this.title, note);
  },
  function (key, values) {
    return values[0];
  },
  { out: { inline: 1 } }
)
```

**Résultat (extrait)** : `Lost in Translation` : 57, `Chinatown` : 25.25, `Knives Out` : 15.5.

Remarque : deux films de même titre seraient fusionnés. On pourrait utiliser `this._id` comme clé pour éviter ce cas.

---

### Question 7 : note moyenne par genre

**Méthode** : une moyenne de moyennes donnerait un poids identique à tous les films, quel que soit le nombre de notes. On émet donc la somme des notes et leur nombre pour chaque genre. `reduce` additionne ces deux valeurs, et `finalize` effectue la division finale.

```javascript
db.films.mapReduce(
  function () {
    if (!this.genre || !this.grades || this.grades.length === 0) return;
    var total = 0;
    this.grades.forEach(function (g) {
      total += g.note;
    });
    var valeur = { total: total, nombre: this.grades.length };
    var genres = Array.isArray(this.genre) ? this.genre : [this.genre];
    genres.forEach(function (genre) {
      emit(genre, valeur);
    });
  },
  function (key, values) {
    var r = { total: 0, nombre: 0 };
    values.forEach(function (v) {
      r.total += v.total;
      r.nombre += v.nombre;
    });
    return r;
  },
  {
    out: { inline: 1 },
    finalize: function (key, v) {
      return v.total / v.nombre;
    }
  }
)
```

**Résultat (extrait)** : `War` : 70, `Histoire` : 83.75, `Science-Fiction` : 54.94, `Drame` : 50.38.

---

### Question 8 : note moyenne par réalisateur

**Méthode** : même principe que la question 7, avec le nom du réalisateur comme clé.

```javascript
db.films.mapReduce(
  function () {
    if (!this.director || !this.grades || this.grades.length === 0) return;
    var total = 0;
    this.grades.forEach(function (g) {
      total += g.note;
    });
    var valeur = { total: total, nombre: this.grades.length };
    var full_name = this.director.first_name + " " + this.director.last_name;
    emit(full_name, valeur);
  },
  function (key, values) {
    var r = { total: 0, nombre: 0 };
    values.forEach(function (v) {
      r.total += v.total;
      r.nombre += v.nombre;
    });
    return r;
  },
  {
    out: { inline: 1 },
    finalize: function (key, v) {
      return v.total / v.nombre;
    }
  }
)
```

**Résultat (extrait)** : `Jean-Pierre Melville` : 72.92, `Steven Spielberg` : 55.48, `David Lynch` : 26.13.

---

### Question 9 : film avec la note maximale la plus élevée

**Méthode** : `reduce` ne compare que les valeurs ayant la même clé. Chaque film émet donc son titre et sa note maximale sous une clé commune, `"film"`. `reduce` garde l'objet dont la note est la plus élevée.

```javascript
db.films.mapReduce(
  function () {
    if (!this.grades || this.grades.length === 0) return;
    var max = 0;
    this.grades.forEach(function (grade) {
      if (grade.note > max) {
        max = grade.note;
      }
    });
    emit("film", { titre: this.title, note: max });
  },
  function (key, values) {
    var meilleur = values[0];
    values.forEach(function (value) {
      if (value.note > meilleur.note) {
        meilleur = value;
      }
    });
    return meilleur;
  },
  { out: { inline: 1 } }
)
```

**Résultat** : **« Star Wars, épisode IX »**, avec une note de **100**.

---

### Question 10 : nombre de notes supérieures à 70

**Méthode** : chaque note supérieure à 70 émet un `1` sous une clé commune, et `reduce` additionne ces `1`.

```javascript
db.films.mapReduce(
  function () {
    if (!this.grades || this.grades.length === 0) return;
    this.grades.forEach(function (grade) {
      if (grade.note > 70) {
        emit("notes_sup_70", 1);
      }
    });
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
)
```

**Résultat** : **317 notes** supérieures à 70.

---

### Question 11 : acteurs par genre, sans doublons

**Méthode** : chaque film émet, pour chacun de ses genres, la liste des noms de ses acteurs. `reduce` fusionne ces listes en utilisant un objet dont les clés sont uniques, puis renvoie la liste des clés. La forme reste un tableau de noms, comme l'exige `reduce`.

```javascript
db.films.mapReduce(
  function () {
    if (!this.genre || !this.actors) return;
    var noms = this.actors.map(function (acteur) {
      return acteur.first_name + " " + acteur.last_name;
    });
    var genres = Array.isArray(this.genre) ? this.genre : [this.genre];
    genres.forEach(function (genre) {
      emit(genre, noms);
    });
  },
  function (key, values) {
    var uniques = {};
    values.forEach(function (liste) {
      liste.forEach(function (nom) {
        uniques[nom] = true;
      });
    });
    return Object.keys(uniques);
  },
  { out: { inline: 1 } }
)
```

**Résultat (extrait)** : pour le genre `Fantastique`, la liste contient notamment `Mark Hamill`, `Carrie Fisher`, `Laura Dern`. Le nombre d'acteurs d'un genre s'obtient avec `.value.length`.

---

### Question 12 : acteurs apparaissant dans le plus grand nombre de films

**Méthode** : on reprend le comptage de la question 4, en triant le résultat par ordre décroissant. Le tri porte sur la liste `results`, car l'option `sort` de `mapReduce` trie les documents d'entrée.

```javascript
db.films.mapReduce(
  function () {
    if (!this.actors) return;
    this.actors.forEach(function (acteur) {
      var nom = acteur.first_name + " " + acteur.last_name;
      emit(nom, 1);
    });
  },
  function (key, values) {
    return Array.sum(values);
  },
  { out: { inline: 1 } }
).results.sort(function (a, b) { return b.value - a.value; })
```

**Résultat (extrait)** :

| Acteur | Films |
|---|---|
| Harrison Ford | 13 |
| Robert De Niro | 8 |
| Kirsten Dunst | 7 |
| Al Pacino | 7 |

---

### Question 13 : classement des films par lettre de grade majoritaire

**Méthode** : `map` compte les lettres de grade du film dans un objet, et garde la lettre la plus fréquente. Le titre est émis sous cette lettre, dans un tableau. `reduce` concatène ces tableaux, ce qui regroupe les films par lettre. Le tableau est nécessaire pour que `reduce` renvoie la même forme que ce qu'elle reçoit.

```javascript
db.films.mapReduce(
  function () {
    if (!this.grades || this.grades.length === 0) return;
    var compte = {};
    this.grades.forEach(function (g) {
      compte[g.grade] = (compte[g.grade] || 0) + 1;
    });
    var majoritaire = null;
    var max = 0;
    Object.keys(compte).forEach(function (lettre) {
      if (compte[lettre] > max) {
        max = compte[lettre];
        majoritaire = lettre;
      }
    });
    emit(majoritaire, [this.title]);
  },
  function (key, values) {
    var titres = [];
    values.forEach(function (liste) {
      titres = titres.concat(liste);
    });
    return titres;
  },
  { out: { inline: 1 } }
)
```

Remarque : en cas d'égalité entre deux lettres, la première rencontrée est retenue.

---

### Question 14 : note moyenne par année de sortie

**Méthode** : même principe que la question 7, avec l'année comme clé.

```javascript
db.films.mapReduce(
  function () {
    if (this.year === undefined || !this.grades || this.grades.length === 0) return;
    var total = 0;
    this.grades.forEach(function (g) {
      total += g.note;
    });
    emit(this.year, { total: total, nombre: this.grades.length });
  },
  function (key, values) {
    var r = { total: 0, nombre: 0 };
    values.forEach(function (v) {
      r.total += v.total;
      r.nombre += v.nombre;
    });
    return r;
  },
  {
    out: { inline: 1 },
    finalize: function (key, v) {
      return v.total / v.nombre;
    }
  }
)
```

**Résultat (extrait)** : `1993` : 73.75, `1970` : 66.25, `1981` : 65.83, `1948` : 30.75.

---

### Question 15 : réalisateurs dont la note moyenne dépasse 80

**Méthode** : le calcul est identique à la question 8. Le filtre est appliqué après MapReduce, dans le shell. Il n'est pas placé dans `reduce`, car la moyenne n'est connue qu'à la fin, dans `finalize`.

```javascript
db.films.mapReduce(
  function () {
    if (!this.director || !this.grades || this.grades.length === 0) return;
    var nom = this.director.first_name + " " + this.director.last_name;
    var total = 0;
    this.grades.forEach(function (g) {
      total += g.note;
    });
    emit(nom, { total: total, nombre: this.grades.length });
  },
  function (key, values) {
    var r = { total: 0, nombre: 0 };
    values.forEach(function (v) {
      r.total += v.total;
      r.nombre += v.nombre;
    });
    return r;
  },
  {
    out: { inline: 1 },
    finalize: function (key, v) {
      return v.total / v.nombre;
    }
  }
).results.filter(function (r) { return r.value > 80; })
```

**Résultat** : **aucun réalisateur** n'a une note moyenne supérieure à 80. La valeur la plus élevée de l'échantillon affiché à la question 8 est de l'ordre de 73.

---

## Conclusion

Ce TP montre comment un calcul agrégé se décompose en deux fonctions. `map` transforme chaque document en paires clé-valeur, et `reduce` combine les valeurs de chaque clé. Plusieurs points demandent une attention particulière :

- le choix de la clé détermine le regroupement, et une clé commune permet de comparer des documents entre eux (questions 9 et 10) ;
- une moyenne se calcule à partir de la somme et du nombre de valeurs, jamais en moyennant des moyennes (questions 7, 8, 14 et 15) ;
- la forme des données doit rester identique entre `map` et `reduce` ;
- les données réelles ne sont pas toujours homogènes (champs `genre` simple ou tableau, libellés de genres dans deux langues), et il faut le vérifier avant d'écrire la requête.
