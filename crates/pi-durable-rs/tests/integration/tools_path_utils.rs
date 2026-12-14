//! How the file tools place a model's path (`tools::path_utils`), through `read`, `edit` and `write` on a real
//! directory: a name holding U+3000, U+00A0 or U+202F is read, edited and written as written, beside a sibling spelled
//! with a plain space; a plain space typed for a macOS screenshot's U+202F, or a no-break space typed for a plain one,
//! still finds the file; a write never rewrites the name; a read of nothing fails on the path as written. Only the given
//! spelling is varied, each placed only once the ones before it named nothing, in order and once; an entry named as
//! written wins even when it can't be opened; an edit found by another spelling names that spelling.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use pi_durable_rs::env::node::NodeExecutionEnv;
use pi_durable_rs::env::{ExecutionEnv, FileError, FileErrorCode};
use pi_durable_rs::harness::types::{ToolExecutionResult, ToolRegistration, ToolReturn};
use pi_durable_rs::tools::ReadToolOptions;
use pi_durable_rs::tools::path_utils::{ToolPath, resolve_read_tool_path};
use pi_durable_rs::tools::{create_edit_tool, create_read_tool, create_write_tool};
use pi_durable_rs_ai::types::TextOrImageContent;
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use serde_json::json;

use crate::env_node::path_to_file_url;
use crate::tools::{HookEnv, Hooks, fake_api, node_env, symlink};

const CJK: &str = "会議\u{3000}メモ.md";
const CJK_PLAIN: &str = "会議 メモ.md";
const NBSP: &str = "my\u{00A0}notes.md";
const NBSP_PLAIN: &str = "my notes.md";
const SCREENSHOT: &str = "Screenshot 2024-01-01 at 10.00.00\u{202F}AM.png";
const SCREENSHOT_PLAIN: &str = "Screenshot 2024-01-01 at 10.00.00 AM.png";

/// A fresh directory, removed when dropped.
struct Folder(tempfile::TempDir);

impl Folder {
    /// A fresh directory holding `files` (name to text).
    fn new(files: &[(&str, &str)]) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("pi-durable-paths-")
            .tempdir()
            .unwrap();
        let folder = Self(dir);
        for (name, text) in files {
            std::fs::write(folder.join(name), text).unwrap();
        }
        folder
    }

    fn path(&self) -> String {
        self.0.path().to_string_lossy().into_owned()
    }

    /// `name` in the directory.
    fn join(&self, name: &str) -> String {
        self.0.path().join(name).to_string_lossy().into_owned()
    }

    fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.join(name)).unwrap()
    }

    /// The names in it, sorted.
    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.0.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

fn sorted(names: &[&str]) -> Vec<String> {
    let mut names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    names.sort();
    names
}

/// Runs `tool` with `args` in `dir`, with only an environment (the coding tools need nothing else here).
async fn run(
    tool: &ToolRegistration,
    args: JsonValue,
    dir: &str,
) -> Result<ToolExecutionResult, AbortReason> {
    let env: Arc<dyn ExecutionEnv> = Arc::new(node_env(dir));
    let ToolReturn::Result(result) =
        (tool.execute)(args, fake_api(Some(env)), BACKGROUND_CONTEXT.clone()).await?
    else {
        panic!("the coding tools never park")
    };
    Ok(result)
}

fn text(result: &ToolExecutionResult) -> String {
    result
        .output
        .iter()
        .flat_map(|output| output.iter())
        .filter_map(|part| match part {
            TextOrImageContent::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect()
}

async fn read(dir: &str, path: &str) -> Result<String, AbortReason> {
    let result = run(
        &create_read_tool(ReadToolOptions::default()),
        json!({ "path": path }),
        dir,
    )
    .await?;
    Ok(text(&result))
}

async fn edit(dir: &str, path: &str) -> Result<ToolExecutionResult, AbortReason> {
    run(
        &create_edit_tool(),
        json!({ "path": path, "edits": [{ "oldText": "before", "newText": "after" }] }),
        dir,
    )
    .await
}

async fn write(dir: &str, path: &str, content: &str) {
    run(
        &create_write_tool(),
        json!({ "path": path, "content": content }),
        dir,
    )
    .await
    .unwrap();
}

mod a_name_holding_a_unicode_space_read_as_written {
    use super::*;

    async fn reads_and_edits_it_not_its_plain_space_sibling(name: &str, plain: &str) {
        let dir = Folder::new(&[(name, "before: real"), (plain, "before: sibling")]);
        assert_eq!(read(&dir.path(), name).await.unwrap(), "before: real");
        edit(&dir.path(), name).await.unwrap();
        assert_eq!(dir.read(name), "after: real");
        assert_eq!(dir.read(plain), "before: sibling");
    }

    async fn reads_it_alone(name: &str) {
        let dir = Folder::new(&[(name, "only")]);
        assert_eq!(read(&dir.path(), name).await.unwrap(), "only");
    }

    #[tokio::test]
    async fn reads_and_edits_a_cjk_name_with_u3000_not_its_plain_space_sibling() {
        reads_and_edits_it_not_its_plain_space_sibling(CJK, CJK_PLAIN).await;
    }

    #[tokio::test]
    async fn reads_and_edits_a_name_with_u00a0_not_its_plain_space_sibling() {
        reads_and_edits_it_not_its_plain_space_sibling(NBSP, NBSP_PLAIN).await;
    }

    #[tokio::test]
    async fn reads_and_edits_a_macos_screenshot_name_with_u202f_not_its_plain_space_sibling() {
        reads_and_edits_it_not_its_plain_space_sibling(SCREENSHOT, SCREENSHOT_PLAIN).await;
    }

    #[tokio::test]
    async fn reads_a_cjk_name_with_u3000_alone() {
        reads_it_alone(CJK).await;
    }

    #[tokio::test]
    async fn reads_a_name_with_u00a0_alone() {
        reads_it_alone(NBSP).await;
    }

    #[tokio::test]
    async fn reads_a_macos_screenshot_name_with_u202f_alone() {
        reads_it_alone(SCREENSHOT).await;
    }

    #[tokio::test]
    async fn fails_on_the_path_as_written_when_nothing_matches() {
        let dir = Folder::new(&[]);
        let failure = read(&dir.path(), CJK).await.unwrap_err();
        let error = failure
            .downcast_ref::<FileError>()
            .expect("the read fails with a FileError");
        assert_eq!(error.path.as_deref(), Some(dir.join(CJK).as_str()));
    }
}

mod a_spelling_a_model_gets_wrong_read_through_the_fallbacks {
    use super::*;

    #[tokio::test]
    async fn finds_a_macos_screenshots_u202f_name_from_a_plain_space() {
        let dir = Folder::new(&[(SCREENSHOT, "before: shot")]);
        assert_eq!(
            read(&dir.path(), SCREENSHOT_PLAIN).await.unwrap(),
            "before: shot"
        );
        edit(&dir.path(), SCREENSHOT_PLAIN).await.unwrap();
        assert_eq!(dir.names(), [SCREENSHOT]);
        assert_eq!(dir.read(SCREENSHOT), "after: shot");
    }

    #[tokio::test]
    async fn finds_a_plain_space_name_from_a_no_break_or_ideographic_space() {
        let dir = Folder::new(&[(NBSP_PLAIN, "notes"), (CJK_PLAIN, "memo")]);
        assert_eq!(read(&dir.path(), NBSP).await.unwrap(), "notes");
        assert_eq!(read(&dir.path(), CJK).await.unwrap(), "memo");
    }

    #[tokio::test]
    async fn finds_a_plain_space_names_variant_from_a_no_break_space() {
        let name = "Capture d\u{2019}écran 2024-01-01.png";
        let dir = Folder::new(&[(name, "capture")]);
        assert_eq!(
            read(&dir.path(), "Capture d'écran\u{00A0}2024-01-01.png")
                .await
                .unwrap(),
            "capture"
        );
    }
}

mod a_write {
    use super::*;

    async fn creates_it_exactly_leaving_its_plain_space_sibling_alone(name: &str, plain: &str) {
        let dir = Folder::new(&[(plain, "sibling")]);
        write(&dir.path(), name, "written").await;
        assert_eq!(dir.names(), sorted(&[name, plain]));
        assert_eq!(dir.read(name), "written");
        assert_eq!(dir.read(plain), "sibling");
    }

    #[tokio::test]
    async fn creates_a_cjk_name_with_u3000_exactly_leaving_its_plain_space_sibling_alone() {
        creates_it_exactly_leaving_its_plain_space_sibling_alone(CJK, CJK_PLAIN).await;
    }

    #[tokio::test]
    async fn creates_a_name_with_u00a0_exactly_leaving_its_plain_space_sibling_alone() {
        creates_it_exactly_leaving_its_plain_space_sibling_alone(NBSP, NBSP_PLAIN).await;
    }

    #[tokio::test]
    async fn creates_a_macos_screenshot_name_with_u202f_exactly_leaving_its_plain_space_sibling_alone()
     {
        creates_it_exactly_leaving_its_plain_space_sibling_alone(SCREENSHOT, SCREENSHOT_PLAIN)
            .await;
    }

    #[tokio::test]
    async fn never_rewrites_the_name_to_an_existing_variant() {
        let dir = Folder::new(&[(SCREENSHOT, "shot")]);
        write(&dir.path(), SCREENSHOT_PLAIN, "new").await;
        assert_eq!(dir.names(), sorted(&[SCREENSHOT, SCREENSHOT_PLAIN]));
        assert_eq!(dir.read(SCREENSHOT), "shot");
    }
}

mod the_spellings_tried {
    use super::*;

    fn nfd(text: &str) -> String {
        icu_normalizer::DecomposingNormalizerBorrowed::new_nfd()
            .normalize(text)
            .into_owned()
    }

    /// `path`'s forms in the order tried: as given, U+202F before AM, NFD, a curly apostrophe, NFD and curly.
    fn forms(path: &str) -> Vec<String> {
        let decomposed = nfd(path);
        vec![
            path.to_owned(),
            path.replacen(" AM.", "\u{202F}AM.", 1),
            decomposed.clone(),
            path.replacen('\'', "\u{2019}", 1),
            decomposed.replacen('\'', "\u{2019}", 1),
        ]
    }

    /// Each item once, in order.
    fn unique(items: impl IntoIterator<Item = String>) -> Vec<String> {
        let mut seen = HashSet::new();
        items
            .into_iter()
            .filter(|item| seen.insert(item.clone()))
            .collect()
    }

    type Place = Box<dyn Fn(&str) -> String + Send + Sync>;
    /// Answers `exists` for a path, given how many paths were asked about, this one included.
    type Answer = Box<dyn Fn(&str, usize) -> Result<bool, FileError> + Send + Sync>;

    /// An environment placing paths with `place` and answering `exists` with `answer`, recording both.
    struct FakePlaces {
        place: Place,
        answer: Answer,
        placed: Mutex<Vec<String>>,
        asked: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Hooks for FakePlaces {
        async fn absolute_path(
            &self,
            _env: &NodeExecutionEnv,
            path: &str,
            _context: &Context,
        ) -> Result<String, FileError> {
            self.placed.lock().push(path.to_owned());
            Ok((self.place)(path))
        }

        async fn exists(
            &self,
            _env: &NodeExecutionEnv,
            path: &str,
            _context: &Context,
        ) -> Result<bool, FileError> {
            let count = {
                let mut asked = self.asked.lock();
                asked.push(path.to_owned());
                asked.len()
            };
            (self.answer)(path, count)
        }
    }

    fn fake_env(
        place: impl Fn(&str) -> String + Send + Sync + 'static,
        answer: impl Fn(&str, usize) -> Result<bool, FileError> + Send + Sync + 'static,
    ) -> Arc<HookEnv<FakePlaces>> {
        HookEnv::new(
            "/work",
            FakePlaces {
                place: Box::new(place),
                answer: Box::new(answer),
                placed: Mutex::new(Vec::new()),
                asked: Mutex::new(Vec::new()),
            },
        )
    }

    fn placed(env: &HookEnv<FakePlaces>) -> Vec<String> {
        env.hooks.placed.lock().clone()
    }

    fn asked(env: &HookEnv<FakePlaces>) -> Vec<String> {
        env.hooks.asked.lock().clone()
    }

    async fn resolve(env: &dyn ExecutionEnv, path: &str) -> Result<ToolPath, AbortReason> {
        resolve_read_tool_path(env, path, &BACKGROUND_CONTEXT).await
    }

    fn posix_place(path: &str) -> String {
        format!("/work/{path}")
    }

    /// Where Windows places a plain name in `C:\work`.
    fn windows_place(path: &str) -> String {
        format!("C:\\work\\{path}")
    }

    /// The lookup asks about each place in order and once, and stops at the `hit`th; past the last it ends at the
    /// path as written.
    async fn tries_each_place_in_order_and_once(place: fn(&str) -> String, hit: usize) {
        let path = "d'\u{00e9}\u{3000} AM.txt";
        let expected = unique(
            forms(path)
                .into_iter()
                .chain(forms("d'\u{00e9}  AM.txt"))
                .map(|form| place(&form)),
        );
        assert_eq!(expected.len(), 10);
        let env = fake_env(place, move |_, count| Ok(count == hit + 1));
        let found = resolve(&*env, path).await.unwrap();
        assert_eq!(
            found.absolute_path,
            expected.get(hit).unwrap_or(&expected[0]).clone()
        );
        assert_eq!(asked(&env), expected[..(hit + 1).min(expected.len())]);
    }

    macro_rules! lookup_order_cases {
        ($place:ident; $($name:ident => $hit:expr),+ $(,)?) => {
            $(
                #[tokio::test]
                async fn $name() {
                    tries_each_place_in_order_and_once($place, $hit).await;
                }
            )+
        };
    }

    mod tries_each_place_in_order_and_once_stopping_at_the_first_that_exists_posix {
        use super::*;

        lookup_order_cases!(posix_place;
            at_the_path_as_written => 0,
            at_the_screenshot_space => 1,
            at_nfd => 2,
            at_a_curly_apostrophe => 3,
            at_nfd_and_curly => 4,
            at_plain_spaces => 5,
            at_plain_spaces_and_the_screenshot_space => 6,
            at_plain_spaces_and_nfd => 7,
            at_plain_spaces_and_a_curly_apostrophe => 8,
            at_plain_spaces_nfd_and_curly => 9,
            at_none => 10,
        );
    }

    mod tries_each_place_in_order_and_once_stopping_at_the_first_that_exists_windows {
        use super::*;

        lookup_order_cases!(windows_place;
            at_the_path_as_written => 0,
            at_the_screenshot_space => 1,
            at_nfd => 2,
            at_a_curly_apostrophe => 3,
            at_nfd_and_curly => 4,
            at_plain_spaces => 5,
            at_plain_spaces_and_the_screenshot_space => 6,
            at_plain_spaces_and_nfd => 7,
            at_plain_spaces_and_a_curly_apostrophe => 8,
            at_plain_spaces_nfd_and_curly => 9,
            at_none => 10,
        );
    }

    #[tokio::test]
    async fn finds_the_first_spelling_a_normalization_insensitive_store_holds() {
        let files: Arc<Mutex<HashSet<String>>> = Arc::default();
        let store = files.clone();
        let env = fake_env(posix_place, move |path, _| {
            Ok(store.lock().contains(&nfd(path)))
        });
        let path = "10 AM.d'\u{00e9}\u{2000}memo";
        let names = unique(
            forms(path)
                .into_iter()
                .chain(forms(&path.replace('\u{2000}', " "))),
        );
        for name in &names {
            files.lock().insert(nfd(&posix_place(name)));
        }
        let held = |name: &&String| files.lock().contains(&nfd(&posix_place(name)));
        while let Some(next) = names.iter().find(held) {
            assert_eq!(
                resolve(&*env, path).await.unwrap().absolute_path,
                posix_place(next)
            );
            files.lock().remove(&nfd(&posix_place(next)));
        }
    }

    #[tokio::test]
    async fn places_each_spelling_only_once_the_ones_before_it_named_nothing() {
        let env = fake_env(posix_place, |_, _| Ok(true));
        assert_eq!(
            resolve(&*env, NBSP).await.unwrap(),
            ToolPath {
                spelling: NBSP.to_owned(),
                absolute_path: posix_place(NBSP),
            }
        );
        assert_eq!(placed(&env), [NBSP]);
        assert_eq!(asked(&env), [posix_place(NBSP)]);
    }

    /// A file URL's forms are written back name by name, percent-encoded: a `%`, `\`, tab or `#` in a name stays in it.
    #[cfg(not(windows))]
    async fn edits_only_the_plain_space_spelling_of_its_url(given: &str, wrong: &str) {
        let dir = Folder::new(&[]);
        let expected = dir.join(&given.replace('\u{3000}', " "));
        let sibling = dir.join(wrong);
        std::fs::create_dir_all(std::path::Path::new(&sibling).parent().unwrap()).unwrap();
        std::fs::write(&expected, "before").unwrap();
        std::fs::write(&sibling, "before").unwrap();
        edit(&dir.path(), &path_to_file_url(&dir.join(given)))
            .await
            .unwrap();
        assert_eq!(
            [
                std::fs::read_to_string(&expected).unwrap(),
                std::fs::read_to_string(&sibling).unwrap()
            ],
            ["after", "before"]
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn edits_only_the_plain_space_spelling_of_a_percent_names_url() {
        edits_only_the_plain_space_spelling_of_its_url("Q%20A\u{3000}B.md", "Q A\u{3000}B.md")
            .await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn edits_only_the_plain_space_spelling_of_a_backslash_names_url() {
        edits_only_the_plain_space_spelling_of_its_url("Q\\A\u{3000}B.md", "Q/A\u{3000}B.md").await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn edits_only_the_plain_space_spelling_of_a_tab_names_url() {
        edits_only_the_plain_space_spelling_of_its_url("Q\tA\u{3000}B.md", "QA\u{3000}B.md").await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn edits_only_the_plain_space_spelling_of_a_hash_names_url() {
        edits_only_the_plain_space_spelling_of_its_url("Q#A\u{3000}B.md", "Q/A\u{3000}B.md").await;
    }

    async fn edits_it_through_its_own_url(name: &str) {
        let dir = Folder::new(&[(name, "before")]);
        edit(&dir.path(), &path_to_file_url(&dir.join(name)))
            .await
            .unwrap();
        assert_eq!(dir.read(name), "after");
    }

    #[tokio::test]
    async fn edits_a_percent_name_through_its_own_url() {
        edits_it_through_its_own_url("100%.md").await;
    }

    #[tokio::test]
    async fn edits_a_percent_and_u3000_name_through_its_own_url() {
        edits_it_through_its_own_url("100%\u{3000}done.md").await;
    }

    async fn keeps_the_file_urls_prefix_in_its_forms(prefix: &str) {
        let env = fake_env(|path| path.to_owned(), |_, _| Ok(false));
        resolve(&*env, &format!("{prefix}/10%20AM.txt"))
            .await
            .unwrap();
        assert_eq!(
            placed(&env)[..2],
            [
                format!("{prefix}/10%20AM.txt"),
                format!("{prefix}/10%E2%80%AFAM.txt")
            ]
        );
    }

    #[tokio::test]
    async fn keeps_a_file_urls_drive_in_its_forms() {
        keeps_the_file_urls_prefix_in_its_forms("file:///C:/notes").await;
    }

    #[tokio::test]
    async fn keeps_a_file_urls_host_in_its_forms() {
        keeps_the_file_urls_prefix_in_its_forms("file://server/share").await;
    }

    // The fake store places POSIX paths, which a file URL on Windows cannot name.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn varies_a_file_urls_decoded_path_the_url_as_given_first() {
        let dir = Folder::new(&[("10\u{202F}AM.txt", "needle")]);
        assert_eq!(
            read(&dir.path(), &path_to_file_url(&dir.join("10 AM.txt")))
                .await
                .unwrap(),
            "needle"
        );
        let env = fake_env(|path| path.to_owned(), |_, _| Ok(false));
        let url = path_to_file_url("/work/caf\u{00e9} 10 AM.txt");
        resolve(&*env, &url).await.unwrap();
        let placed = placed(&env);
        assert_eq!(placed[0], url);
        assert!(placed.contains(&path_to_file_url("/work/caf\u{00e9} 10\u{202F}AM.txt")));
    }

    #[tokio::test]
    async fn stops_on_a_file_where_a_folder_was_expected_never_editing_a_sibling_folders_file() {
        let dir = Folder::new(&[("my\u{3000}dir", "a file")]);
        std::fs::create_dir(dir.join("my dir")).unwrap();
        std::fs::write(dir.join("my dir/file.md"), "before").unwrap();
        assert!(edit(&dir.path(), "my\u{3000}dir/file.md").await.is_err());
        assert_eq!(dir.read("my dir/file.md"), "before");
    }

    #[tokio::test]
    async fn asks_nothing_about_a_path_with_one_spelling() {
        let env = fake_env(posix_place, |_, _| Ok(true));
        assert_eq!(
            resolve(&*env, "plan.md").await.unwrap(),
            ToolPath {
                spelling: "plan.md".to_owned(),
                absolute_path: "/work/plan.md".to_owned(),
            }
        );
        assert!(asked(&env).is_empty());
    }

    /// Under the Windows folder `prefix`, the lookup moves past a spelling that names nothing and ends at a check that
    /// fails, with its error.
    async fn ends_the_lookup_on_a_failing_check(prefix: &'static str) {
        let place = move |path: &str| format!("{prefix}\\{path}");
        let input = "10\u{202F}AM.txt";
        let missing = fake_env(place, |_, _| Ok(false));
        assert_eq!(
            resolve(&*missing, input).await.unwrap().absolute_path,
            place(input)
        );
        assert_eq!(asked(&missing), [place(input), place("10 AM.txt")]);
        let failing = fake_env(place, |_, _| {
            Err(FileError::new(
                FileErrorCode::Unknown,
                "offline",
                None,
                None,
            ))
        });
        let error = resolve(&*failing, input).await.unwrap_err();
        assert!(error.to_string().contains("offline"), "{error}");
        assert_eq!(asked(&failing).len(), 1);
    }

    #[tokio::test]
    async fn ends_the_lookup_on_a_failing_check_on_a_drive() {
        ends_the_lookup_on_a_failing_check("C:\\work").await;
    }

    #[tokio::test]
    async fn ends_the_lookup_on_a_failing_check_on_a_unc_share() {
        ends_the_lookup_on_a_failing_check("\\\\server\\share\\a").await;
    }

    #[tokio::test]
    async fn varies_only_the_given_spelling_never_the_working_folder() {
        let root = Folder::new(&[]);
        let cwd = root.join("O'Brien");
        std::fs::create_dir(&cwd).unwrap();
        std::fs::create_dir(root.join("O\u{2019}Brien")).unwrap();
        std::fs::write(root.join("O\u{2019}Brien/plan.md"), "before").unwrap();
        assert!(edit(&cwd, "plan.md").await.is_err());
        assert_eq!(root.read("O\u{2019}Brien/plan.md"), "before");
    }

    /// With every spelling from the `first`th on written to disk, the lookup finds the first of them still there, or
    /// with none the path as written. A store that treats NFC and NFD as one name (APFS) also holds the NFC twin of a
    /// written NFD name, which comes before it.
    async fn finds_the_first_spelling_on_disk(space: char, first: usize) {
        let dir = Folder::new(&[]);
        let env: Arc<dyn ExecutionEnv> = Arc::new(node_env(&dir.path()));
        let path = format!("10 AM.d'\u{00e9}{space}memo");
        let names = unique(
            forms(&path)
                .into_iter()
                .chain(forms(&path.replace(space, " "))),
        );
        assert_eq!(names.len(), 10);
        for name in &names[first..] {
            std::fs::write(dir.join(name), "x").unwrap();
        }
        let on_disk = |name: &&String| std::path::Path::new(&dir.join(name)).exists();
        let expected = names.iter().find(on_disk).unwrap_or(&path);
        assert_eq!(
            resolve(&*env, &path).await.unwrap().absolute_path,
            dir.join(expected)
        );
    }

    macro_rules! on_disk_cases {
        ($space:expr; $($name:ident => $first:expr),+ $(,)?) => {
            $(
                #[tokio::test]
                async fn $name() {
                    finds_the_first_spelling_on_disk($space, $first).await;
                }
            )+
        };
    }

    macro_rules! on_disk_spaces {
        ($($space_name:ident => $space:expr),+ $(,)?) => {
            $(
                mod $space_name {
                    use super::*;

                    on_disk_cases!($space;
                        from_the_path_as_written => 0,
                        from_the_screenshot_space => 1,
                        from_nfd => 2,
                        from_a_curly_apostrophe => 3,
                        from_nfd_and_curly => 4,
                        from_plain_spaces => 5,
                        from_plain_spaces_and_the_screenshot_space => 6,
                        from_plain_spaces_and_nfd => 7,
                        from_plain_spaces_and_a_curly_apostrophe => 8,
                        from_plain_spaces_nfd_and_curly => 9,
                        with_none => 10,
                    );
                }
            )+
        };
    }

    mod finds_the_first_spelling_on_disk_for {
        use super::*;

        on_disk_spaces!(
            u00a0 => '\u{00A0}',
            u2000 => '\u{2000}',
            u2001 => '\u{2001}',
            u2002 => '\u{2002}',
            u2003 => '\u{2003}',
            u2004 => '\u{2004}',
            u2005 => '\u{2005}',
            u2006 => '\u{2006}',
            u2007 => '\u{2007}',
            u2008 => '\u{2008}',
            u2009 => '\u{2009}',
            u200a => '\u{200A}',
            u202f => '\u{202F}',
            u205f => '\u{205F}',
            u3000 => '\u{3000}',
        );
    }
}

mod an_entry_named_as_written_wins_over_other_spellings {
    use super::*;

    #[tokio::test]
    async fn is_a_folder_read_and_edit_fail_on_it_the_sibling_stays() {
        let dir = Folder::new(&[(CJK_PLAIN, "before")]);
        std::fs::create_dir(dir.join(CJK)).unwrap();
        assert!(read(&dir.path(), CJK).await.is_err());
        assert!(edit(&dir.path(), CJK).await.is_err());
        assert_eq!(dir.read(CJK_PLAIN), "before");
    }

    #[tokio::test]
    async fn is_a_link_to_a_file_edit_changes_the_file_it_links_to_the_sibling_stays() {
        let dir = Folder::new(&[("target", "before"), (CJK_PLAIN, "before")]);
        symlink("target", &dir.join(CJK));
        edit(&dir.path(), CJK).await.unwrap();
        assert_eq!(dir.read("target"), "after");
        assert_eq!(dir.read(CJK_PLAIN), "before");
    }
}

mod an_edit_found_by_another_spelling {
    use super::*;

    #[tokio::test]
    async fn names_that_spelling_in_its_message_and_patch() {
        let dir = Folder::new(&[(CJK_PLAIN, "before")]);
        let result = edit(&dir.path(), CJK).await.unwrap();
        assert_eq!(
            text(&result),
            format!("Successfully replaced 1 block(s) in {CJK_PLAIN}.")
        );
        let patch = result.details.as_ref().unwrap()["patch"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(patch.contains(CJK_PLAIN), "{patch}");
        assert!(!patch.contains(CJK), "{patch}");
    }
}
