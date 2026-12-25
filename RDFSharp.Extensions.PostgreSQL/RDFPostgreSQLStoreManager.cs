/*
   Copyright 2012-2026 Marco De Salvo

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

using Npgsql;
using System;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.PostgreSQL
{
    /// <summary>
    /// RDFPostgreSQLStoreManager handles initialization of a store backed on PostgreSQL engine
    /// </summary>
    internal class RDFPostgreSQLStoreManager
    {
        /// <summary>
        /// Connection string to the PostgreSQL database that the manager initializes
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the PostgreSQL database addressed by the given connection string
        /// </summary>
        internal RDFPostgreSQLStoreManager(string connectionString)
        {
            //The manager keeps only the connection string and opens its own connections when it works
            _connectionString = connectionString;
        }

        /// <summary>
        /// Ensures that the Quadruples table exists in the PostgreSQL database
        /// </summary>
        internal async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check and is returned to the pool afterwards
#if NET8_0_OR_GREATER
            await
#endif
            using (NpgsqlConnection pgSqlConnection = new NpgsqlConnection(_connectionString))
            {
                //The probe and the creation both need an open connection
                await pgSqlConnection.OpenAsync();

                //The table is created only when missing so that an existing store keeps its quadruples
                if (!await TableExistsAsync(pgSqlConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(pgSqlConnection);
            }
        }

        /// <summary>
        /// Checks if the table with the given name exists in the schema search path of the given connection
        /// </summary>
        private static async Task<bool> TableExistsAsync(NpgsqlConnection connection, string tableName)
        {
            //A failed probe must not abort the initialization
            try
            {
                //The table is resolved through the connection's search_path like the unqualified statements of the store do
#if NET8_0_OR_GREATER
                await
#endif
                using (NpgsqlCommand command = new NpgsqlCommand("SELECT to_regclass(@TableName) IS NOT NULL", connection))
                {
                    //PostgreSQL folds unquoted identifiers to lower case
                    command.Parameters.AddWithValue("TableName", tableName.ToLowerInvariant());

                    //The probe yields a single boolean that says whether the name resolves to a table
                    object tableExistence = await command.ExecuteScalarAsync();

                    //An unknown table resolves to null, so the check holds only for an existing one
                    return Convert.ToBoolean(tableExistence);
                }
            }
            catch
            {
                //A failed probe is treated as a missing table so that the creation runs and reports the real error
                return false;
            }
        }

        /// <summary>
        /// Creates the Quadruples table with the indexes which serve the CSPOL patterns
        /// </summary>
        private static async Task CreateQuadruplesTableAsync(NpgsqlConnection connection)
        {
            //Table and indexes are created by one batch so that a store never exists without its indexes
#if NET8_0_OR_GREATER
            await
#endif
            using (NpgsqlCommand createCommand = new NpgsqlCommand("CREATE TABLE quadruples (\"quadrupleid\" BIGINT NOT NULL PRIMARY KEY, \"tripleflavor\" INTEGER NOT NULL, \"contextid\" bigint NOT NULL, \"context\" VARCHAR NOT NULL, \"subjectid\" BIGINT NOT NULL, \"subject\" VARCHAR NOT NULL, \"predicateid\" BIGINT NOT NULL, \"predicate\" VARCHAR NOT NULL, \"objectid\" BIGINT NOT NULL, \"object\" VARCHAR NOT NULL);CREATE INDEX \"idx_contextid\" ON quadruples USING btree (\"contextid\");CREATE INDEX \"idx_subjectid\" ON quadruples USING btree (\"subjectid\");CREATE INDEX \"idx_predicateid\" ON quadruples USING btree (\"predicateid\");CREATE INDEX \"idx_objectid\" ON quadruples USING btree (\"objectid\",\"tripleflavor\");CREATE INDEX \"idx_subjectid_predicateid\" ON quadruples USING btree (\"subjectid\",\"predicateid\");CREATE INDEX \"idx_subjectid_objectid\" ON quadruples USING btree (\"subjectid\",\"objectid\",\"tripleflavor\");CREATE INDEX \"idx_predicateid_objectid\" ON quadruples USING btree (\"predicateid\",\"objectid\",\"tripleflavor\");", connection))
            {
                await createCommand.ExecuteNonQueryAsync();
            }
        }
    }
}