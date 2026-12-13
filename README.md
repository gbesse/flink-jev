# Flink Jev : décisions sémantiques dans Flink SQL

## Boîte de revue / Review inbox / Bandeja de revisión

L'exemple [`review-inbox.sql`](examples/review-inbox.sql) isole les routes `review` et `failure` sans les convertir en `no`. Utilisez un petit échantillon autorisé : chaque ligne peut produire un appel distant.

The [`review-inbox.sql`](examples/review-inbox.sql) example isolates `review` and `failure` routes without converting them to `no`. Use a small permitted sample: each row may make a remote call.

El ejemplo [`review-inbox.sql`](examples/review-inbox.sql) separa las rutas `review` y `failure` sin convertirlas en `no`. Use una muestra pequeña autorizada: cada fila puede realizar una llamada remota.

Connecteur communautaire pour `ML_PREDICT` d'Apache Flink 2.3. Il pose une question oui/non à TypeSafe Jev pour chaque ligne et renvoie une probabilité, une route (`yes`, `no`, `review`, `failure`) et l'empreinte SHA-256 du texte. Les réponses incertaines vont vers `review` ; les erreurs réseau et les réponses invalides vont vers `failure`.

## Installer

Construisez avec Java 17 et Maven 3.9.6 ou plus récent :

```sh
mvn -B verify
```

Placez `target/flink-jev-0.1.2.jar` dans le répertoire `lib` de chaque JobManager et TaskManager, puis redémarrez le cluster. Définissez `JEV_API_KEY` dans l'environnement des TaskManagers. Ne placez jamais la clé dans les options SQL ou un fichier suivi par Git.

```sql
CREATE MODEL jev_review
INPUT (content STRING)
OUTPUT (probability DOUBLE, route STRING, state_sha256 STRING)
WITH (
  'provider' = 'jev',
  'question' = 'La critique recommande-t-elle le film ?',
  'model' = 'jev-1.13.0',
  'threshold' = '0.8',
  'max-input-bytes' = '32768',
  'timeout-ms' = '10000',
  'max-calls-per-task' = '10000'
);

SELECT review_id, route, probability
FROM ML_PREDICT(TABLE reviews, MODEL jev_review, DESCRIPTOR(content));
```

L'exemple suppose une table `reviews` avec `review_id` et `content`. `endpoint` vaut `https://api.typesafe.ai/v1/systemone` par défaut ; une URL HTTP n'est admise que pour `localhost` et `127.0.0.1` lors des tests.

## Exemple : surveiller les routes

Après avoir créé le modèle ci-dessus, [l'exemple SQL](examples/route-monitoring.sql) regroupe les lignes par route. La file `review` réclame une décision humaine et `failure` un traitement d'erreur ; aucune des deux ne doit être interprétée comme `no`. Le SQL suppose la table `reviews` décrite plus haut et émet un appel distant par ligne admissible. Commencez sur un petit échantillon autorisé.

## Comportement et limites

- Chaque ligne éligible effectue un appel distant. Filtrez les lignes en amont et limitez les appels par tâche.
- Les entrées vides ou trop grandes vont vers `review`. Le contenu est envoyé à TypeSafe ; n'utilisez que les flux autorisés.
- `failure` est distinct de `no` pour que les pannes ne deviennent jamais des décisions négatives.
- Le connecteur ne conserve pas les textes dans le résultat ; l'empreinte aide à auditer les décisions sans les recopier.
- Ce premier connecteur attend une colonne texte et un flux append-only. Validez les coûts et la latence avec votre charge réelle.

Licence MIT. Projet communautaire indépendant, sans affiliation avec Apache Flink ou TypeSafe AI.

[English](README.en.md) · [Español](README.es.md)

## Enveloppe / Envelope / Envoltura

FR — Les réponses doivent annoncer le modèle attendu et exactement la question decision ; clés JSON dupliquées et documents JSON supplémentaires sont rejetés vers failure, sans probabilité exploitable.

EN — Responses must name the expected model and exactly the decision question; duplicate JSON keys and trailing JSON documents route to failure without a usable probability.

ES — Las respuestas deben indicar el modelo esperado y exactamente la pregunta decision; claves JSON duplicadas y documentos adicionales van a failure sin probabilidad utilizable.

## HTTP body deadline / Délai du corps HTTP / Plazo del cuerpo HTTP

FR — Le délai couvre aussi le corps HTTP incomplet ; un abonné limité à 100 000 octets annule les réponses excessives. Le résultat failure conserve le condensat de la ligne.

EN — The deadline also covers unfinished HTTP bodies; a 100,000-byte subscriber cancels oversized responses. The failure result keeps the input digest.

ES — El plazo cubre cuerpos HTTP incompletos; un suscriptor de 100 000 bytes cancela respuestas excesivas. El resultado failure conserva el resumen de entrada.


## 2026-11-05 — FR / EN / ES

FR : Compteurs Flink `jevBudgetUsed` et `jevBudgetRemaining` par instance ; réservation CAS saturée au plafond, sans incrément illimité après épuisement. Les lignes suivantes restent en revue et ne déclenchent aucun HTTP. Tests loopback ajoutés ; le compteur ne prouve ni adoption ni facturation.

EN: Per-instance Flink gauges `jevBudgetUsed` and `jevBudgetRemaining`; CAS reservation saturates at budget instead of incrementing indefinitely after exhaustion. Subsequent rows remain review without HTTP. Added loopback tests; counters prove neither adoption nor billing.

ES: Contadores Flink `jevBudgetUsed` y `jevBudgetRemaining` por instancia; reserva CAS saturada en límite sin incrementar indefinidamente tras agotarlo. Filas posteriores quedan en revisión sin HTTP. Pruebas loopback añadidas; contadores no prueban adopción ni facturación.

FR : Maven local absent ; compilation/tests de framework exigés dans la CI exacte avant fusion. EN: Local Maven unavailable; exact CI framework build/tests required before merge. ES: Maven local ausente; CI exacta de compilación/pruebas de framework requerida antes de fusionar.


## 2026-11-12 — FR / EN / ES

FR : Refuser les rétractions et mises à jour non INSERT avant appel et consommation du budget Flink.

EN: Reject non-INSERT changelog rows before Flink provider calls and budget consumption.

ES: Rechazar filas de cambios no INSERT antes de llamadas y consumo de presupuesto Flink.


## Mise à jour / Update / Actualización

La configuration refuse les URL sans hôte avant la première requête, avec un diagnostic explicite.

Reject hostless URLs during Flink endpoint validation.

Rechazar URL sin host al validar el endpoint de Flink.
