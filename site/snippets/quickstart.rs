use aws_ssm_bridge::SessionManager;

#[tokio::main]
async fn main() -> aws_ssm_bridge::Result<std::process::ExitCode> {
    let manager = SessionManager::new().await?;
    let result = manager.run_command("i-0123456789abcdef0", "uname -a").await?;
    if result.success() {
        print!("{}", String::from_utf8_lossy(&result.output));
        Ok(std::process::ExitCode::SUCCESS)
    } else {
        eprintln!("command incomplete or unsuccessful: {result:?}");
        Ok(std::process::ExitCode::FAILURE)
    }
}
