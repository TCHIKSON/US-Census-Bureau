# Modèle de profils économiques par comté

`county_clustering.py` contient l’entraînement et l’évaluation du modèle Spark MLlib KMeans.
Le pipeline appelle cette fonction après la préparation des tables démographiques et économiques.

Le modèle utilise quatre variables standardisées : population, établissements pour 1 000 habitants,
emplois pour 1 000 habitants et masse salariale par emploi. Les variables de volume passent par
`log(1 + x)`. KMeans utilise quatre groupes et une graine fixe (`42`). La silhouette avec distance
euclidienne au carré est enregistrée avec les profils et les affectations.

Docker Compose monte ce module dans le conteneur `spark-analytics`; le conteneur Streamlit ne le charge pas.
