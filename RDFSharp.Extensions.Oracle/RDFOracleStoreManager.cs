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

using Oracle.ManagedDataAccess.Client;
using System;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.Oracle
{
    /// <summary>
    /// RDFOracleStoreManager handles initialization of a store backed on Oracle engine
    /// </summary>
    internal class RDFOracleStoreManager
    {
        /// <summary>
        /// Connection string from which the manager opens the connection used for schema initialization
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the schema addressed by the given connection string
        /// </summary>
        internal RDFOracleStoreManager(string connectionString)
        {
            //The connection is opened later so that constructing the manager never touches the database
            _connectionString = connectionString;
        }

        /// <summary>
        /// Creates the Quadruples table with its indexes when the schema does not have it yet
        /// </summary>
        internal async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check so it is disposed even when the creation fails
#if NET8_0_OR_GREATER
            await
#endif
            using (OracleConnection oracleConnection = new OracleConnection(_connectionString))
            {
                //The existence check and the creation both need an open connection
                await oracleConnection.OpenAsync();

                //Creating the table only when it is missing keeps the initialization idempotent across store instances
                if (!await TableExistsAsync(oracleConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(oracleConnection, new OracleConnectionStringBuilder(oracleConnection.ConnectionString));
            }
        }

        /// <summary>
        /// Checks if a table with the given name exists in the schema of the connecting user
        /// </summary>
        private static async Task<bool> TableExistsAsync(OracleConnection connection, string tableName)
        {
            try
            {
                //USER_TABLES lists only the schema of the connecting user: the one the store reads and writes
#if NET8_0_OR_GREATER
                await
#endif
                using (OracleCommand command = new OracleCommand("SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = :TableName", connection))
                {
                    //Oracle stores unquoted identifiers in upper case
                    command.Parameters.Add(new OracleParameter("TableName", tableName.ToUpperInvariant()));

                    //The scalar is the number of tables matching the name
                    object tableCount = await command.ExecuteScalarAsync();

                    //At least one matching table means the schema is already in place
                    return Convert.ToInt32(tableCount) > 0;
                }
            }
            catch
            {
                //A failing probe is read as a missing table so that the creation attempt reports the real error
                return false;
            }
        }

        /// <summary>
        /// Creates the Quadruples table together with the indexes that serve the CSPOL selection patterns
        /// </summary>
        private static async Task CreateQuadruplesTableAsync(OracleConnection connection, OracleConnectionStringBuilder connectionBuilder)
        {
            //The table is created in the schema of the connecting user which is the one the store queries
#if NET8_0_OR_GREATER
            await
#endif
            using (OracleCommand createCommand = new OracleCommand($"CREATE TABLE {connectionBuilder.UserID}.QUADRUPLES(QUADRUPLEID NUMBER(19, 0) NOT NULL ENABLE,TRIPLEFLAVOR NUMBER(10, 0) NOT NULL ENABLE,CONTEXTID NUMBER(19, 0) NOT NULL ENABLE,CONTEXT VARCHAR2(1000) NOT NULL ENABLE,SUBJECTID NUMBER(19, 0) NOT NULL ENABLE,SUBJECT VARCHAR2(1000) NOT NULL ENABLE,PREDICATEID NUMBER(19, 0) NOT NULL ENABLE,PREDICATE VARCHAR2(1000) NOT NULL ENABLE,OBJECTID NUMBER(19, 0) NOT NULL ENABLE,OBJECT VARCHAR2(1000) NOT NULL ENABLE,PRIMARY KEY(QUADRUPLEID) ENABLE)", connection))
            {
                //Oracle accepts one statement per execution so the table and each index get their own command text
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_CONTEXTID ON {connectionBuilder.UserID}.QUADRUPLES(CONTEXTID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_SUBJECTID ON {connectionBuilder.UserID}.QUADRUPLES(SUBJECTID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_PREDICATEID ON {connectionBuilder.UserID}.QUADRUPLES(PREDICATEID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_OBJECTID ON {connectionBuilder.UserID}.QUADRUPLES(OBJECTID,TRIPLEFLAVOR)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_SUBJECTID_PREDICATEID ON {connectionBuilder.UserID}.QUADRUPLES(SUBJECTID,PREDICATEID)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_SUBJECTID_OBJECTID ON {connectionBuilder.UserID}.QUADRUPLES(SUBJECTID,OBJECTID,TRIPLEFLAVOR)";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = $"CREATE INDEX {connectionBuilder.UserID}.IDX_PREDICATEID_OBJECTID ON {connectionBuilder.UserID}.QUADRUPLES(PREDICATEID,OBJECTID,TRIPLEFLAVOR)";
                await createCommand.ExecuteNonQueryAsync();
            }
        }
    }
}