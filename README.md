
atomic-pouch est une librairie qui permet de simplifier la construction d’applications local-first avec base de données centralisée,
en fournissant aux clients une API analogue à celle d'un ORM relationnel.
Elle garantit des contraintes d'unicité, permet des suppressions en cascades, des jointures efficaces, des transactions atomiques.

Elle utilise CouchDB comme moteur de stockage sur le serveur, et PouchDB sur chacun des clients.
Il n'y a qu'une seule base CouchDB pour une application donnée.
Une réplication bi-directionnelle sélective entre CouchDB et PouchDB est utilisée.

Chaque document métier dans CouchDB représente une ligne d'une table. Un attribut "__type" indique le nom de la table.
Les attributs métier de la table sont directement des attributs de même nom du document.
Les exemples de la documentation font référence à un projet de gestion d'écuries, avec les tables:
- "users": un utilisateur, avec un attribut 'role' ('salesman' ou 'admin')
- "stables": une écurie, associée à un utilisateur
- "horses": un cheval, associé à une écurie
- "examinations": une visite d'écurie à une certaine date
- "horseExamination": l'examen d'un cheval lors d'une visite

atomic-pouch ajoute au dessus de PouchDB une couche JS dont l'API permet :
- de définir les tables manipulées, leurs relations et leurs contraintes
- de garantir leur cohérence relationnelle
- de fournir une persistance locale
- de fournir une synchronisation bidirectionnelle avec la base CouchDB centrale
- de n'accéder qu'aux données auxquelles l'utilisateur est autorisé. En cas de changement d'autorisations, les données locales
qui ne sont plus autorisées sont supprimées
- de fournir des fonctions de gestion des conflits


atomic-pouch utilise MVCC (Multi-Version Concurrency Control), avec des documents versionnés et des commits atomiques.



Distinguer périmètre de réplication et périmètre d'autorisation


# Schema definition
Example:
```
import { defineSchema } from 'atomic-pouch'

export const schema = defineSchema({
   users: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         role: { enum: ['salesman', 'admin'], required: true },
      },
   },

   stables: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         user_id: { type: 'string', required: true,         linkTo: { table: 'users', onDelete: 'restrict' } },
      },
   },

   horses: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         stable_id: { type: 'string', required: true,        linkTo: { table: 'stables', onDelete: 'restrict' } },
      },
   },

   examinations: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         stable_id: { type: 'string', required: true,       linkTo: { table: 'stables', onDelete: 'restrict' } },
         date: { type: 'date', required: true },
      },
   },

   horseExamination: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         horse_id: { type: 'string', required: true,        linkTo: { table: 'horses', onDelete: 'restrict' } },
         examination_id: { type: 'string', required: true,   linkTo: { table: 'examinations', onDelete: 'restrict' } },
      },
      unique: [['horse_id', 'examination_id']],
   },
})
```

```
export const schema = defineSchema({
   user: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         firstname: { type: 'string', required: false },
         lastname: { type: 'string', required: false },
         email: { type: 'string', required: false, unique: true },
      }
   },

   group: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         name: { type: 'string', required: false, unique: true },
      }
   },

   // relations (here: many-to-many between `user` and `group`) need to be explicitely defined
   user_group_relation: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         user_id: { type: 'string', required: true,        linkTo: { table: 'user', onDelete: 'restrict' } },
         group_id: { type: 'string', required: true,        linkTo: { table: 'group', onDelete: 'restrict' } },
      },
      unique: [['user_id', 'group_id']],
   },
})
```

- `onDelete: 'restrict'` blocks deletion of the referenced record while another record points to it
- `onDelete: 'cascade'` deletes the records that point to the referenced record when it is deleted
