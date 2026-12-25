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

using MySql.Data.MySqlClient;
using System;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.MySQL
{
    /// <summary>
    /// RDFMySQLStoreManager handles initialization of a store backed on MySQL engine
    /// </summary>
    internal class RDFMySQLStoreManager
    {
        /// <summary>
        /// Connection string to the MySQL database that the manager initializes
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the MySQL database addressed by the given connection string
        /// </summary>
        internal RDFMySQLStoreManager(string connectionString)
        {
            //The manager keeps only the connection string and opens its own connections when it works
            _connectionString = connectionString;
        }

        /// <summary>
        /// Ensures that the Quadruples table exists in the MySQL database
        /// </summary>
        internal async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check and is returned to the pool afterwards
#if NET8_0_OR_GREATER
            await
#endif
            using (MySqlConnection mySqlConnection = new MySqlConnection(_connectionString))
            {
                //The probe and the creation both need an open connection
                await mySqlConnection.OpenAsync();

                //The table is created only when missing so that an existing store keeps its quadruples
                if (!await TableExistsAsync(mySqlConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(mySqlConnection);
            }
        }

        /// <summary>
        /// Checks if the table with the given name exists in the database of the given connection
        /// </summary>
        private static async Task<bool> TableExistsAsync(MySqlConnection connection, string tableName)
        {
            //A failed probe must not abort the initialization
            try
            {
                //The information_schema catalog lists the tables of every database so the lookup is restricted to the connected one
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand command = new MySqlCommand("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = @DatabaseName AND table_name = @TableName", connection))
                {
                    //Typed values keep the names out of the SQL text
                    command.Parameters.AddWithValue("@DatabaseName", connection.Database);
                    command.Parameters.AddWithValue("@TableName", tableName);

                    //The catalog returns how many tables carry the given name in the database
                    object tableCount = await command.ExecuteScalarAsync();

                    //Any matching table means that the schema is already in place
                    return Convert.ToInt32(tableCount) > 0;
                }
            }
            catch
            {
                //A failed probe is treated as a missing table so that the idempotent CREATE TABLE IF NOT EXISTS decides
                return false;
            }
        }

        /// <summary>
        /// Creates the Quadruples table with the indexes which serve the CSPOL patterns
        /// </summary>
        private static async Task CreateQuadruplesTableAsync(MySqlConnection connection)
        {
            //Table and indexes are created by one statement so that a store never exists without its indexes
#if NET8_0_OR_GREATER
            await
#endif
            using (MySqlCommand createCommand = new MySqlCommand(
                "CREATE TABLE IF NOT EXISTS Quadruples (" +
                "QuadrupleID BIGINT NOT NULL PRIMARY KEY, " +
                "TripleFlavor INT NOT NULL, " +
                "Context VARCHAR(1000) NOT NULL, " +
                "ContextID BIGINT NOT NULL, " +
                "Subject VARCHAR(1000) NOT NULL, " +
                "SubjectID BIGINT NOT NULL, " +
                "Predicate VARCHAR(1000) NOT NULL, " +
                "PredicateID BIGINT NOT NULL, " +
                "Object VARCHAR(1000) NOT NULL, " +
                "ObjectID BIGINT NOT NULL, " +
                "INDEX IDX_ContextID(ContextID), " +
                "INDEX IDX_SubjectID(SubjectID), " +
                "INDEX IDX_PredicateID(PredicateID), " +
                "INDEX IDX_ObjectID(ObjectID,TripleFlavor), " +
                "INDEX IDX_SubjectID_PredicateID(SubjectID,PredicateID), " +
                "INDEX IDX_SubjectID_ObjectID(SubjectID,ObjectID,TripleFlavor), " +
                "INDEX IDX_PredicateID_ObjectID(PredicateID,ObjectID,TripleFlavor)" +
                ") ENGINE=InnoDB;", connection))
            {
                //Runs the creation whose InnoDB engine supports the transactions that the store opens around its writes
                await createCommand.ExecuteNonQueryAsync();
            }
        }
    }
}