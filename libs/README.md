# Installer MySQL Connector/J pour PySpark

Le test vise MySQL Server 8.0.44 sur localhost, port 3306, avec Spark 4.2.0,
Java 21 et Python 3.12.10. La base retail_intelligence et le compte
retail_user doivent déjà exister.

1. Depuis les [archives officielles MySQL](https://downloads.mysql.com/archives/c-j/),
   sélectionner Connector/J 9.7.0 et télécharger l’archive ZIP « Platform Independent ».
2. Extraire mysql-connector-j-9.7.0.jar et le placer directement dans le dossier
   libs à la racine du dépôt. Git ignore ce fichier. Si le JAR est déjà présent,
   cette étape est inutile.
3. Depuis la racine, lancer dans un nouveau terminal intégré de VS Code
   utilisant la configuration Java et Spark du projet.

   ```powershell
   python data_engineering/test_jdbc.py
   ```

Saisir le mot de passe à l’invite masquée. Le script charge le pilote
com.mysql.cj.jdbc.Driver via spark.jars et utilise
jdbc:mysql://localhost:3306/retail_intelligence sans identifiants dans l’URL.
Aucune configuration globale du classpath n’est nécessaire.

Les trois tableaux doivent afficher 1, la version du serveur (8.0.44 attendue)
et retail_intelligence. Vérifier ces valeurs à l’écran. Le code de sortie 0
indique que les requêtes se sont exécutées et que Spark a été arrêté.
Aucune table n’est lue ou modifiée.