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

using System;
using System.Data.SQLite;
using System.IO;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.SQLite
{
    /// <summary>
    /// RDFSQLiteStoreManager handles initialization of a store backed on SQLite engine
    /// </summary>
    internal class RDFSQLiteStoreManager
    {
        /// <summary>
        /// Connection string to the SQLite database that the manager initializes
        /// </summary>
        private readonly string _connectionString;

        /// <summary>
        /// Builds a manager that initializes the SQLite database addressed by the given connection string
        /// </summary>
        internal RDFSQLiteStoreManager(string connectionString)
            => _connectionString = connectionString;

        /// <summary>
        /// Ensures that the SQLite database file and its Quadruples table exist
        /// </summary>
        internal async Task InitializeDatabaseAndTableAsync()
        {
            //The file must exist before a table can be created inside it
            await EnsureDatabaseExistsAsync();

            //A store opened on an empty database file still needs its Quadruples table
            await EnsureQuadruplesTableExistsAsync();
        }

        /// <summary>
        /// Ensures that the SQLite database file exists (creating it with its folder when missing)
        /// </summary>
        private async Task EnsureDatabaseExistsAsync()
        {
            //The data source is the path of the database file
            string dataSource = new SQLiteConnectionStringBuilder(_connectionString).DataSource;

            //An existing database must be left untouched while a missing one has to be created
            if (File.Exists(dataSource))
            {
                //An existing file is only probed so that an unreachable or unreadable database fails here
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteConnection sqliteConnection = new SQLiteConnection(_connectionString))
                    await sqliteConnection.OpenAsync();
            }
            else
            {
                //The folder of the file is resolved to know whether it has to be created first
                string directory = Path.GetDirectoryName(dataSource);

                //A bare file name has no folder to create and an existing folder must not be recreated
                if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
                    Directory.CreateDirectory(directory);

                //Creating the file up front gives the store a valid database to open
                SQLiteConnection.CreateFile(dataSource);
            }
        }

        /// <summary>
        /// Ensures that the Quadruples table exists in the SQLite database
        /// </summary>
        private async Task EnsureQuadruplesTableExistsAsync()
        {
            //The connection lives only for the schema check and is returned to the pool afterwards
#if NET8_0_OR_GREATER
            await
#endif
            using (SQLiteConnection sqliteConnection = new SQLiteConnection(_connectionString))
            {
                //The probe and the creation both need an open connection
                await sqliteConnection.OpenAsync();

                //The table is created only when missing so that an existing store keeps its quadruples
                if (!await TableExistsAsync(sqliteConnection, "Quadruples"))
                    await CreateQuadruplesTableAsync(sqliteConnection);
            }
        }

        /// <summary>
        /// Checks if the table with the given name exists in the SQLite database
        /// </summary>
        private static async Task<bool> TableExistsAsync(SQLiteConnection sqliteConnection, string tableName)
        {
            //The sqlite_master catalog lists every table of the database file
#if NET8_0_OR_GREATER
            await
#endif
            using (SQLiteCommand command = new SQLiteCommand($"SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='{tableName}'", sqliteConnection))
            {
                //The catalog returns how many tables carry the given name
                object tableCount = await command.ExecuteScalarAsync();

                //Any matching table means that the schema is already in place
                return Convert.ToInt32(tableCount) > 0;
            }
        }

        /// <summary>
        /// Creates the Quadruples table and the indexes which serve the CSPOL patterns
        /// </summary>
        private static async Task CreateQuadruplesTableAsync(SQLiteConnection sqliteConnection)
        {
            //All the schema statements share one command and run on the connection of the caller
#if NET8_0_OR_GREATER
            await
#endif
            using (SQLiteCommand createCommand = sqliteConnection.CreateCommand())
            {
                //The quadruple hash is the primary key while the plain columns keep the RDF values and the ID columns the hashes for lookups
                createCommand.CommandText = @"
                    CREATE TABLE IF NOT EXISTS Quadruples (
                        QuadrupleID INTEGER PRIMARY KEY,
                        TripleFlavor INTEGER NOT NULL,
                        Context TEXT,
                        ContextID INTEGER NOT NULL,
                        Subject TEXT,
                        SubjectID INTEGER NOT NULL,
                        Predicate TEXT,
                        PredicateID INTEGER NOT NULL,
                        Object TEXT,
                        ObjectID INTEGER NOT NULL
                    );";
                await createCommand.ExecuteNonQueryAsync();

                //Guarantees that the same quadruple is never stored twice
                createCommand.CommandText = "CREATE UNIQUE INDEX IF NOT EXISTS IX_Quadruples_QuadrupleID ON Quadruples(QuadrupleID);";
                await createCommand.ExecuteNonQueryAsync();

                //Serve the patterns that give only a context or a subject or a predicate
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_ContextID ON Quadruples(ContextID);";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_SubjectID ON Quadruples(SubjectID);";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_PredicateID ON Quadruples(PredicateID);";
                await createCommand.ExecuteNonQueryAsync();

                //Serves the patterns that give an object or a literal which always travel with the triple flavor
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_ObjectID_TripleFlavor ON Quadruples(ObjectID, TripleFlavor);";
                await createCommand.ExecuteNonQueryAsync();

                //Serve the patterns that combine two or three of subject and predicate and object
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_SubjectID_PredicateID ON Quadruples(SubjectID, PredicateID);";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_SubjectID_ObjectID_TripleFlavor ON Quadruples(SubjectID, ObjectID, TripleFlavor);";
                await createCommand.ExecuteNonQueryAsync();
                createCommand.CommandText = "CREATE INDEX IF NOT EXISTS IX_Quadruples_PredicateID_ObjectID_TripleFlavor ON Quadruples(PredicateID, ObjectID, TripleFlavor);";
                await createCommand.ExecuteNonQueryAsync();
            }
        }
    }
}