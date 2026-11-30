export function defineSchema(tables) {
   if (!tables || typeof tables !== 'object' || Array.isArray(tables)) {
      throw new TypeError('defineSchema expects an object of table definitions')
   }

   return tables
}
