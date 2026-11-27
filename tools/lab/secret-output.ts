export function assertSecretOutputAbsent(text: string, canaries: readonly (string | undefined)[]): void {
	if (canaries.some((value) => value && text.includes(value))) throw new Error('data_output_secret_leak');
}
