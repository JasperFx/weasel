import { defineConfig } from 'vitepress'

export default defineConfig({
    title: 'Weasel',
    description: 'Database schema management and migration for .NET',
    head: [
      ['link', { rel: 'icon', href: '/weasel.png' }]
    ],

    themeConfig: {
      logo: '/weasel.png',

      nav: [
        { text: 'Guide', link: '/guide/' },
        { text: 'CLI Tools', link: '/cli/' },
        {
          text: 'Databases',
          items: [
            { text: 'PostgreSQL', link: '/postgresql/' },
            { text: 'SQL Server', link: '/sqlserver/' },
            { text: 'Oracle', link: '/oracle/' },
            { text: 'MySQL', link: '/mysql/' },
            { text: 'SQLite', link: '/sqlite/' },
            { text: 'Firebird', link: '/firebird/' }
          ]
        },
        { text: 'EF Core', link: '/efcore/' },
        { text: 'Blog', link: '/blog/' },
        {
          text: 'Resources',
          items: [
            { text: 'NuGet Packages', link: 'https://www.nuget.org/profiles/jeremydmiller' },
            { text: 'GitHub', link: 'https://github.com/JasperFx/weasel' },
            { text: 'JasperFx Software', link: 'https://jasperfx.net' },
            { text: 'Support Plans', link: 'https://jasperfx.net/support-plans/' }
          ]
        }
      ],

      sidebar: [
        {
          text: 'Getting Started',
          collapsed: false,
          items: [
            { text: 'Introduction', link: '/guide/' },
            { text: 'Installation', link: '/guide/installation' },
            { text: 'Quick Start', link: '/guide/quickstart' },
            { text: 'Choosing a Schema Management Approach', link: '/guide/schema-management' },
            { text: 'Upgrading to 10.0', link: '/release-10-0' },
            { text: 'Migrating from 9.x to 10.0', link: '/migration-guide-10' },
            { text: 'Migrating from 8.x to 9.0', link: '/migration-guide' },
            { text: 'Upgrading to 9.48', link: '/release-9-48' },
            { text: 'Upgrading to 9.47', link: '/release-9-47' },
            { text: 'Upgrading to 9.46', link: '/release-9-46' },
            { text: 'Upgrading to 9.45', link: '/release-9-45' },
            { text: 'Upgrading to 9.44', link: '/release-9-44' },
            { text: 'Upgrading to 9.43', link: '/release-9-43' },
            { text: 'Upgrading to 9.42', link: '/release-9-42' },
            { text: 'Upgrading to 9.41', link: '/release-9-41' },
            { text: 'Upgrading to 9.40', link: '/release-9-40' },
            { text: 'Upgrading to 9.39', link: '/release-9-39' },
            { text: 'Upgrading to 9.38', link: '/release-9-38' },
            { text: 'Upgrading to 9.37', link: '/release-9-37' },
            { text: 'Upgrading to 9.36', link: '/release-9-36' },
            { text: 'Upgrading to 9.35', link: '/release-9-35' },
            { text: 'Upgrading to 9.34', link: '/release-9-34' },
            { text: 'Upgrading to 9.33', link: '/release-9-33' },
            { text: 'Upgrading to 9.32', link: '/release-9-32' },
            { text: 'Upgrading to 9.31', link: '/release-9-31' },
            { text: 'Upgrading to 9.30', link: '/release-9-30' },
            { text: 'Upgrading to 9.29', link: '/release-9-29' },
            { text: 'Upgrading to 9.28', link: '/release-9-28' },
            { text: 'Upgrading to 9.27', link: '/release-9-27' },
            { text: 'Upgrading to 9.26', link: '/release-9-26' },
            { text: 'Upgrading to 9.25', link: '/release-9-25' }
          ]
        },
        {
          text: 'Core Concepts',
          collapsed: false,
          items: [
            { text: 'Schema Objects', link: '/core/schema-objects' },
            { text: 'Schema Migrations', link: '/core/schema-migrations' },
            { text: 'Command Builders & Batching', link: '/core/command-builders' },
            { text: 'Version-Checked Deletes', link: '/core/version-checked-deletes' },
            { text: 'Union Shapes', link: '/core/union-shapes' },
            { text: 'Foreign Key Write Order', link: '/core/foreign-key-write-order' },
            { text: 'Extension Methods', link: '/core/extension-methods' },
            { text: 'Multi-Tenancy', link: '/core/multi-tenancy' },
            { text: 'Provider Trait Matrix', link: '/core/provider-trait-matrix' },
            { text: 'Object Type Support', link: '/core/object-types' },
            { text: 'Identifiers & Quoting', link: '/core/identifiers' },
            { text: 'Triggers', link: '/core/triggers' },
            { text: 'Stored Procedures & Functions', link: '/core/procedures' }
          ]
        },
        {
          text: 'Command Line Tools',
          collapsed: false,
          items: [
            { text: 'Setup & Integration', link: '/cli/' },
            { text: 'db-apply', link: '/cli/db-apply' },
            { text: 'db-assert', link: '/cli/db-assert' },
            { text: 'db-patch', link: '/cli/db-patch' },
            { text: 'db-dump', link: '/cli/db-dump' },
            { text: 'db-list', link: '/cli/db-list' }
          ]
        },
        {
          text: 'PostgreSQL',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/postgresql/' },
            { text: 'Tables', link: '/postgresql/tables' },
            { text: 'Partitioning', link: '/postgresql/partitioning' },
            { text: 'Functions', link: '/postgresql/functions' },
            { text: 'Sequences', link: '/postgresql/sequences' },
            { text: 'Views', link: '/postgresql/views' },
            { text: 'Extensions', link: '/postgresql/extensions' },
            { text: 'NetTopologySuite', link: '/postgresql/nts' }
          ]
        },
        {
          text: 'SQL Server',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/sqlserver/' },
            { text: 'Tables', link: '/sqlserver/tables' },
            { text: 'Partitioning', link: '/sqlserver/partitioning' },
            { text: 'Stored Procedures', link: '/sqlserver/procedures' },
            { text: 'Functions', link: '/sqlserver/functions' },
            { text: 'Sequences', link: '/sqlserver/sequences' },
            { text: 'Table Types', link: '/sqlserver/table-types' }
          ]
        },
        {
          text: 'Oracle',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/oracle/' },
            { text: 'Tables', link: '/oracle/tables' },
            { text: 'Sequences', link: '/oracle/sequences' }
          ]
        },
        {
          text: 'MySQL',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/mysql/' },
            { text: 'Tables', link: '/mysql/tables' },
            { text: 'Sequences', link: '/mysql/sequences' }
          ]
        },
        {
          text: 'SQLite',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/sqlite/' },
            { text: 'Tables', link: '/sqlite/tables' },
            { text: 'Views', link: '/sqlite/views' },
            { text: 'JSON Support', link: '/sqlite/json' },
            { text: 'PRAGMA Settings', link: '/sqlite/pragmas' },
            { text: 'Functions and Extensions', link: '/sqlite/functions' },
            { text: 'SqliteHelper', link: '/sqlite/helper' }
          ]
        },
        {
          text: 'Firebird',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/firebird/' },
            { text: 'Tables', link: '/firebird/tables' },
            { text: 'Sequences', link: '/firebird/sequences' },
            { text: 'Views', link: '/firebird/views' },
            { text: 'Functions', link: '/firebird/functions' },
            { text: 'Stored Procedures', link: '/firebird/procedures' },
            { text: 'Triggers', link: '/firebird/triggers' }
          ]
        },
        {
          text: 'EF Core Integration',
          collapsed: true,
          items: [
            { text: 'Overview', link: '/efcore/' },
            { text: 'Table Mapping', link: '/efcore/table-mapping' },
            { text: 'Migrations', link: '/efcore/migrations' },
            { text: 'Migration Generation', link: '/efcore/migration-generation' },
            { text: 'Schema Mapping Customization', link: '/efcore/schema-customization' },
            { text: 'Mixed EF + Critter Stack Apps', link: '/efcore/migration-coexistence' },
            { text: 'JSON Columns', link: '/efcore/json-columns' },
            { text: 'Database Reset for Testing', link: '/efcore/database-cleaner' },
            { text: 'Batch Queries', link: '/efcore/batch-queries' }
          ]
        },
        {
          text: 'Blog',
          collapsed: true,
          items: [
            { text: 'All Posts', link: '/blog/' },
            { text: 'Weasel Grows Up on EF Core', link: '/blog/efcore-9.18' }
          ]
        }
      ],

      socialLinks: [
        { icon: 'github', link: 'https://github.com/JasperFx/weasel' }
      ],

      editLink: {
        pattern: 'https://github.com/JasperFx/weasel/edit/master/docs/:path'
      },

      footer: {
        message: 'Released under the MIT License.',
        copyright: 'Copyright JasperFx Software'
      },

      search: {
        provider: 'local'
      }
    },

    markdown: {
      config(md) {
        // ```mermaid fences become a <Mermaid> component that renders client-side (theme/Mermaid.vue).
        // This replaces vitepress-plugin-mermaid, which peers on mermaid 10 || 11 (weasel#729).
        const fence = md.renderer.rules.fence!
        md.renderer.rules.fence = (tokens, idx, options, env, self) => {
          const token = tokens[idx]
          if (token.info.trim() === 'mermaid') {
            return `<Mermaid code="${encodeURIComponent(token.content)}" />`
          }
          return fence(tokens, idx, options, env, self)
        }
      }
    }
  })
